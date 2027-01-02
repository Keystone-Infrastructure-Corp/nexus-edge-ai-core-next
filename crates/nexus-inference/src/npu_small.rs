//! SPEC-289 — where the small detector may run on an Intel NPU.
//!
//! NPU builds have placed boxes wrongly before, so a generation and input
//! shape join [`PASSED`] only after `cargo xtask detector-compare` passes on
//! that hardware. SPEC-289 holds the results.

use std::path::Path;

/// PCI device id of an NPU generation, and the shapes that passed on it.
type Passed = (&'static str, &'static [(u32, u32)]);

const PASSED: &[Passed] = &[];

/// Why this core's NPU cannot run the small detector at `w`x`h`; `None` when
/// it can.
pub(crate) fn refusal(w: u32, h: u32) -> Option<String> {
    check(
        intel_npu_id(Path::new("/sys/class/accel")).as_deref(),
        (w, h),
        PASSED,
    )
}

fn check(npu: Option<&str>, (w, h): (u32, u32), passed: &[Passed]) -> Option<String> {
    let Some(npu) = npu else {
        return Some(
            "detector size `s` is refused: this core runs the `npu` backend, and its NPU could \
             not be identified"
                .to_owned(),
        );
    };
    let shapes = passed
        .iter()
        .find(|(id, _)| *id == npu)
        .map_or(&[][..], |(_, shapes)| shapes);
    if shapes.contains(&(w, h)) {
        return None;
    }
    let runs = if shapes.is_empty() {
        "at any shape yet".to_owned()
    } else {
        let list: Vec<String> = shapes.iter().map(|(w, h)| format!("{w}x{h}")).collect();
        format!("at {w}x{h}, only at {}", list.join(", "))
    };
    Some(format!(
        "detector size `s` is refused: this core runs the `npu` backend, and the small detector \
         is not cleared for this NPU ({npu}) {runs}"
    ))
}

/// The PCI device id of the Intel NPU under `class` (`/sys/class/accel`).
fn intel_npu_id(class: &Path) -> Option<String> {
    let read = |path: std::path::PathBuf| {
        std::fs::read_to_string(path)
            .ok()
            .map(|s| s.trim().to_ascii_lowercase())
    };
    (0..4).find_map(|n| {
        let device = class.join(format!("accel{n}/device"));
        if read(device.join("vendor"))? != "0x8086" {
            return None;
        }
        read(device.join("device"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: &[Passed] = &[("0x643e", &[(512, 288), (1024, 576)])];

    #[test]
    fn only_a_shape_that_passed_on_this_generation_is_allowed() {
        assert_eq!(check(Some("0x643e"), (512, 288), ONE), None);
        let why = check(Some("0x643e"), (1536, 864), ONE).unwrap();
        assert!(why.contains("only at 512x288, 1024x576"), "{why}");
        // A generation that failed, or was never tested, has no entry.
        let why = check(Some("0x7d1d"), (512, 288), ONE).unwrap();
        assert!(why.contains("(0x7d1d) at any shape yet"), "{why}");
        let why = check(None, (512, 288), ONE).unwrap();
        assert!(why.contains("could not be identified"), "{why}");
    }

    #[test]
    fn the_npu_is_read_past_another_vendors_accelerator() {
        let class = tempfile::tempdir().unwrap();
        for (n, vendor, device) in [(0, "0x1e60", "0x2864"), (1, "0x8086", "0x643E")] {
            let dir = class.path().join(format!("accel{n}/device"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("vendor"), format!("{vendor}\n")).unwrap();
            std::fs::write(dir.join("device"), format!("{device}\n")).unwrap();
        }
        assert_eq!(intel_npu_id(class.path()).as_deref(), Some("0x643e"));
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(intel_npu_id(empty.path()), None);
    }
}
