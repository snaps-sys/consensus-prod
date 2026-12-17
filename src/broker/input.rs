use crate::inference::v1;
use std::fmt;
use std::path::Path;

pub const INPUT_SHAPE: [i64; 4] = [1, 3, 224, 224];
pub const INPUT_BYTES: usize = 3 * 224 * 224 * 4;
pub const INPUT_DTYPE: i32 = v1::DType::DtypeFloat32 as i32;

const IMAGENET_MEAN: [f32; 3] = [0.485, 0.456, 0.406];
const IMAGENET_STD: [f32; 3] = [0.229, 0.224, 0.225];

#[derive(Debug)]
pub enum PhotoError {
    Task(tokio::task::JoinError),
    Decode(image::ImageError),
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

fn preprocess(path: &Path) -> Result<Vec<u8>, PhotoError> {
    let image = image::open(path).map_err(PhotoError::Decode)?;
    let resized = image
        .resize_exact(224, 224, image::imageops::FilterType::Triangle)
        .to_rgb8();
    let mut payload = Vec::with_capacity(INPUT_BYTES);
    for channel in 0..3 {
        for pixel in resized.pixels() {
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
        let value = |index: usize| {
            f32::from_le_bytes(
                bytes[index * 4..index * 4 + 4]
                    .try_into()
                    .expect("float bytes"),
            )
        };
        let expected = |channel: usize, raw: u8| {
            (f32::from(raw) / 255.0 - IMAGENET_MEAN[channel]) / IMAGENET_STD[channel]
        };
        assert!((value(0) - expected(0, 10)).abs() < 1e-6);
        assert!((value(plane) - expected(1, 20)).abs() < 1e-6);
        assert!((value(2 * plane) - expected(2, 30)).abs() < 1e-6);
    }

    #[test]
    fn preprocess_reports_decode_error() {
        let path = std::env::temp_dir().join(format!(
            "consensus-input-missing-{}.png",
            std::process::id()
        ));
        let error = preprocess(&path).expect_err("missing photo should fail");
        assert!(matches!(error, PhotoError::Decode(_)));
        assert!(error.to_string().starts_with("cannot decode photo: "));
    }
}
