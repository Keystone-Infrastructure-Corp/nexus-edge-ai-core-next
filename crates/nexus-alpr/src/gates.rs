//! The gates in front of the models: frame width, plate width and sharpness.

use crate::RUNG_WIDTH;

/// Whether a frame is wide enough to work on at all.
pub fn frame_is_wide_enough(frame_w: u32) -> bool {
    frame_w >= RUNG_WIDTH
}

/// A width measured on a frame `frame_w` pixels wide, scaled to the
/// [`RUNG_WIDTH`] rung.
pub fn rung_px(px: f32, frame_w: u32) -> f32 {
    px * RUNG_WIDTH as f32 / frame_w as f32
}

/// Variance of the 3x3 Laplacian (4-neighbour) of the grey image of a packed
/// RGB24 crop, over its interior pixels. 0 for a crop under 3 by 3.
pub fn sharpness(rgb: &[u8], w: u32, h: u32) -> f32 {
    let (w, h) = (w as usize, h as usize);
    if w < 3 || h < 3 || rgb.len() < w * h * 3 {
        return 0.0;
    }
    // Integer BT.601 luma, so a grey pixel keeps its exact value.
    let grey: Vec<i64> = rgb[..w * h * 3]
        .as_chunks::<3>()
        .0
        .iter()
        .map(|p| (299 * i64::from(p[0]) + 587 * i64::from(p[1]) + 114 * i64::from(p[2])) / 1000)
        .collect();
    let mut sum = 0.0f64;
    let mut sum_sq = 0.0f64;
    for y in 1..h - 1 {
        for x in 1..w - 1 {
            let i = y * w + x;
            let lap = (grey[i - 1] + grey[i + 1] + grey[i - w] + grey[i + w] - 4 * grey[i]) as f64;
            sum += lap;
            sum_sq += lap * lap;
        }
    }
    let n = ((w - 2) * (h - 2)) as f64;
    let mean = sum / n;
    (sum_sq / n - mean * mean) as f32
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MIN_PLATE_PX, MIN_SHARPNESS};

    fn patch(w: u32, h: u32, px: impl Fn(u32, u32) -> u8) -> Vec<u8> {
        let mut out = Vec::new();
        for y in 0..h {
            for x in 0..w {
                let v = px(x, y);
                out.extend_from_slice(&[v, v, v]);
            }
        }
        out
    }

    #[test]
    fn frames_narrower_than_the_rung_are_skipped() {
        assert!(!frame_is_wide_enough(1024));
        assert!(!frame_is_wide_enough(1535));
        assert!(frame_is_wide_enough(1536));
        assert!(frame_is_wide_enough(3840));
    }

    #[test]
    fn widths_from_a_wider_frame_are_scaled_to_the_rung() {
        assert_eq!(rung_px(200.0, 1536), 200.0);
        assert_eq!(rung_px(200.0, 3072), 100.0);
        assert!(rung_px(200.0, 3072) < MIN_PLATE_PX as f32);
    }

    #[test]
    fn a_flat_patch_is_not_sharp() {
        let flat = patch(40, 12, |_, _| 128);
        assert_eq!(sharpness(&flat, 40, 12), 0.0);
        assert!(sharpness(&flat, 40, 12) < MIN_SHARPNESS);
    }

    #[test]
    fn a_checkerboard_is_sharp() {
        let board = patch(40, 12, |x, y| if (x + y) % 2 == 0 { 255 } else { 0 });
        // Every interior Laplacian is +-4 * 255, so the variance is 1020^2.
        assert_eq!(sharpness(&board, 40, 12), 1_040_400.0);
        assert!(sharpness(&board, 40, 12) >= MIN_SHARPNESS);
    }

    #[test]
    fn a_crop_under_three_pixels_is_not_sharp() {
        let board = patch(2, 2, |x, y| if (x + y) % 2 == 0 { 255 } else { 0 });
        assert_eq!(sharpness(&board, 2, 2), 0.0);
    }
}
