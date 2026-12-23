use crate::inference::v1;
use image::ImageError;
use std::fmt;
use std::io::ErrorKind;
use std::path::Path;

pub const INPUT_SHAPE: [i64; 4] = [1, 3, 224, 224];
pub const INPUT_BYTES: usize = 3 * 224 * 224 * 4;
pub const INPUT_DTYPE: i32 = v1::DType::DtypeFloat32 as i32;

const RESIZE_SHORTER_EDGE: u32 = 256;
const CROP_SIZE: u32 = 224;
const IMAGENET_MEAN: [f32; 3] = [0.485, 0.456, 0.406];
const IMAGENET_STD: [f32; 3] = [0.229, 0.224, 0.225];

#[derive(Debug)]
pub enum PhotoError {
    Task(tokio::task::JoinError),
    Decode(ImageError),
}

impl PhotoError {
    /// Returns `true` only for transient OS I/O errors; missing files, decode errors, and task
    /// panics are terminal so jobs do not spin forever.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        let Self::Decode(ImageError::IoError(error)) = self else {
            return false;
        };
        matches!(
            error.kind(),
            ErrorKind::Interrupted | ErrorKind::TimedOut | ErrorKind::WouldBlock
        ) || is_transient_os_error(error)
    }
}

#[cfg(unix)]
fn is_transient_os_error(error: &std::io::Error) -> bool {
    // POSIX ENFILE (23) and EMFILE (24).
    matches!(error.raw_os_error(), Some(23 | 24))
}

#[cfg(not(unix))]
fn is_transient_os_error(_error: &std::io::Error) -> bool {
    false
}

impl fmt::Display for PhotoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(_) => f.write_str("photo preprocessing task failed"),
            Self::Decode(error) => write!(f, "cannot decode photo: {error}"),
        }
    }
}

impl std::error::Error for PhotoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Task(error) => Some(error),
            Self::Decode(error) => Some(error),
        }
    }
}

/// decodes a shared `photo_path` into an RGB normalized 1x3x224x224 float32 tensor.
///
/// # Errors
/// returns a photo error when the file is missing, undecodable, or the preprocessing task fails.
pub async fn load_photo(path: &Path) -> Result<Vec<u8>, PhotoError> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || preprocess(&path))
        .await
        .map_err(PhotoError::Task)?
}

fn resized_dimensions(width: u32, height: u32, shorter_edge: u32) -> (u32, u32) {
    let shorter = width.min(height).max(1);
    if width <= height {
        let scaled = u64::from(height) * u64::from(shorter_edge) / u64::from(shorter);
        let new_h = u32::try_from(scaled).unwrap_or(u32::MAX).max(shorter_edge);
        (shorter_edge, new_h)
    } else {
        let scaled = u64::from(width) * u64::from(shorter_edge) / u64::from(shorter);
        let new_w = u32::try_from(scaled).unwrap_or(u32::MAX).max(shorter_edge);
        (new_w, shorter_edge)
    }
}

fn preprocess(path: &Path) -> Result<Vec<u8>, PhotoError> {
    let image = image::open(path).map_err(PhotoError::Decode)?;
    let (new_w, new_h) = resized_dimensions(image.width(), image.height(), RESIZE_SHORTER_EDGE);
    // Match torchvision Resize(256) + CenterCrop(224) with PIL bilinear (FilterType::Triangle).
    let resized = image.resize_exact(new_w, new_h, image::imageops::FilterType::Triangle);
    let left = (new_w - CROP_SIZE) / 2;
    let top = (new_h - CROP_SIZE) / 2;
    let cropped = resized.crop_imm(left, top, CROP_SIZE, CROP_SIZE).to_rgb8();
    let mut payload = Vec::with_capacity(INPUT_BYTES);
    for channel in 0..3 {
        for pixel in cropped.pixels() {
            let value = (f32::from(pixel[channel]) / 255.0 - IMAGENET_MEAN[channel])
                / IMAGENET_STD[channel];
            payload.extend_from_slice(&value.to_le_bytes());
        }
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tensor_value(bytes: &[u8], index: usize) -> f32 {
        f32::from_le_bytes(
            bytes[index * 4..index * 4 + 4]
                .try_into()
                .expect("float bytes"),
        )
    }

    fn normalized(channel: usize, raw: u8) -> f32 {
        (f32::from(raw) / 255.0 - IMAGENET_MEAN[channel]) / IMAGENET_STD[channel]
    }

    #[test]
    fn preprocess_returns_chw_layout() {
        let path = std::env::temp_dir().join(format!("consensus-input-{}.png", std::process::id()));
        image::RgbImage::from_pixel(2, 2, image::Rgb([10, 20, 30]))
            .save(&path)
            .expect("write png");
        let bytes = preprocess(&path).expect("preprocess png");
        let _ = std::fs::remove_file(&path);
        assert_eq!(bytes.len(), INPUT_BYTES);
        let plane = 224 * 224;
        assert!((tensor_value(&bytes, 0) - normalized(0, 10)).abs() < 1e-6);
        assert!((tensor_value(&bytes, plane) - normalized(1, 20)).abs() < 1e-6);
        assert!((tensor_value(&bytes, 2 * plane) - normalized(2, 30)).abs() < 1e-6);
    }

    #[test]
    fn preprocess_preserves_aspect_ratio_and_center_crops() {
        let path =
            std::env::temp_dir().join(format!("consensus-input-aspect-{}.png", std::process::id()));
        // Wide 512x256 image: outer quarters red, center half green.
        // Resize(256) yields 512x256; CenterCrop(224) keeps only the green center.
        let mut img = image::RgbImage::from_pixel(512, 256, image::Rgb([255, 0, 0]));
        for y in 0..256 {
            for x in 128..384 {
                img.put_pixel(x, y, image::Rgb([0, 255, 0]));
            }
        }
        img.save(&path).expect("write wide png");
        let bytes = preprocess(&path).expect("preprocess wide png");
        let _ = std::fs::remove_file(&path);
        assert_eq!(bytes.len(), INPUT_BYTES);
        let plane = 224 * 224;
        // Top-left pixel of the crop must be green, proving outer red edges were cropped out.
        assert!((tensor_value(&bytes, 0) - normalized(0, 0)).abs() < 1e-4);
        assert!((tensor_value(&bytes, plane) - normalized(1, 255)).abs() < 1e-4);
        assert_eq!(resized_dimensions(512, 256, 256), (512, 256));
        assert_eq!(resized_dimensions(256, 512, 256), (256, 512));
    }

    #[test]
    fn preprocess_reports_decode_error() {
        let path = std::env::temp_dir().join(format!(
            "consensus-input-missing-{}.png",
            std::process::id()
        ));
        let error = preprocess(&path).expect_err("missing photo should fail");
        assert!(matches!(error, PhotoError::Decode(_)));
        assert!(!error.is_retryable());
        assert!(error.to_string().starts_with("cannot decode photo: "));
    }

    #[test]
    fn photo_error_classifies_transient_io() {
        for kind in [
            ErrorKind::Interrupted,
            ErrorKind::TimedOut,
            ErrorKind::WouldBlock,
        ] {
            let err = PhotoError::Decode(ImageError::IoError(std::io::Error::from(kind)));
            assert!(err.is_retryable(), "expected {kind:?} to be retryable");
        }
        for kind in [ErrorKind::NotFound, ErrorKind::PermissionDenied] {
            let err = PhotoError::Decode(ImageError::IoError(std::io::Error::from(kind)));
            assert!(!err.is_retryable(), "expected {kind:?} to be terminal");
        }
    }
}
