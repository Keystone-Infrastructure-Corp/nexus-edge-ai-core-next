//! Per-character consensus over the reads of one track.

use crate::{PlateText, RawRead};

/// The consensus text of `reads` and its mean winning share, or `None` when no
/// read has a character.
///
/// Only the reads of the most common length are kept; a tie between lengths
/// goes to the length whose reads have the higher summed confidence. At each
/// position every kept read votes its confidence for its character; the winner
/// is the character with the highest sum, and its share is that sum divided by
/// the number of kept reads. The result is the mean share over the positions,
/// so one read's share is its mean confidence and a disagreement lowers it.
/// Ties go to the first length or character met, in read order.
pub fn consensus(reads: &[RawRead]) -> Option<(PlateText, f32)> {
    consensus_kept(reads).map(|(text, share, _)| (text, share))
}

/// [`consensus`] with the number of kept reads.
pub(crate) fn consensus_kept(reads: &[RawRead]) -> Option<(PlateText, f32, usize)> {
    let reads: Vec<&RawRead> = reads.iter().filter(|r| !r.chars.is_empty()).collect();
    // (length, reads, summed confidence), in the order the lengths are met.
    let mut lengths: Vec<(usize, usize, f32)> = Vec::new();
    for r in &reads {
        let conf: f32 = r.chars.iter().map(|c| c.1).sum();
        match lengths.iter_mut().find(|l| l.0 == r.chars.len()) {
            Some(l) => {
                l.1 += 1;
                l.2 += conf;
            }
            None => lengths.push((r.chars.len(), 1, conf)),
        }
    }
    let mut best = *lengths.first()?;
    for &l in &lengths[1..] {
        if (l.1, l.2) > (best.1, best.2) {
            best = l;
        }
    }
    let kept: Vec<&RawRead> = reads
        .into_iter()
        .filter(|r| r.chars.len() == best.0)
        .collect();
    let mut text = String::with_capacity(best.0);
    let mut shares = 0.0;
    for i in 0..best.0 {
        let mut votes: Vec<(char, f32)> = Vec::new();
        for r in &kept {
            let (ch, conf) = r.chars[i];
            match votes.iter_mut().find(|v| v.0 == ch) {
                Some(v) => v.1 += conf,
                None => votes.push((ch, conf)),
            }
        }
        let mut win = votes[0];
        for &v in &votes[1..] {
            if v.1 > win.1 {
                win = v;
            }
        }
        text.push(win.0);
        shares += win.1 / kept.len() as f32;
    }
    Some((PlateText::new(text), shares / best.0 as f32, kept.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str, conf: &[f32]) -> RawRead {
        assert_eq!(text.chars().count(), conf.len());
        RawRead {
            chars: text.chars().zip(conf.iter().copied()).collect(),
        }
    }

    fn run(reads: &[RawRead]) -> (String, f32) {
        let (text, share) = consensus(reads).expect("a consensus");
        (text.expose().to_string(), share)
    }

    fn close(a: f32, b: f32) -> bool {
        (a - b).abs() < 1e-5
    }

    #[test]
    fn no_read_gives_none() {
        assert!(consensus(&[]).is_none());
        assert!(consensus(&[RawRead::default(), RawRead::default()]).is_none());
    }

    #[test]
    fn keeps_the_reads_of_the_most_common_length() {
        let reads = [
            read("ABC", &[0.9, 0.9, 0.9]),
            read("ABCD", &[1.0, 1.0, 1.0, 1.0]),
            read("ABC", &[0.8, 0.8, 0.8]),
        ];
        let (text, share) = run(&reads);
        assert_eq!(text, "ABC");
        assert!(close(share, 0.85), "{share}");
    }

    #[test]
    fn a_length_tie_goes_to_the_higher_summed_confidence() {
        let reads = [read("AB", &[0.5, 0.5]), read("XYZ", &[0.9, 0.9, 0.9])];
        let (text, share) = run(&reads);
        assert_eq!(text, "XYZ");
        assert!(close(share, 0.9), "{share}");
    }

    #[test]
    fn votes_are_weighted_by_confidence_and_shared_over_kept_reads() {
        // One confident B outweighs two unsure X; its share is 0.9 / 3.
        let reads = [
            read("AB", &[0.9, 0.9]),
            read("AX", &[0.9, 0.3]),
            read("AX", &[0.9, 0.3]),
        ];
        let (text, share) = run(&reads);
        assert_eq!(text, "AB");
        assert!(close(share, (0.9 + 0.3) / 2.0), "{share}");
    }

    #[test]
    fn a_character_tie_goes_to_the_first_read() {
        let reads = [read("AB", &[0.8, 0.8]), read("AC", &[0.8, 0.8])];
        let (text, share) = run(&reads);
        assert_eq!(text, "AB");
        assert!(close(share, (0.8 + 0.4) / 2.0), "{share}");
    }

    #[test]
    fn one_read_shares_its_mean_confidence() {
        let (text, share) = run(&[read("AB", &[0.6, 1.0])]);
        assert_eq!(text, "AB");
        assert!(close(share, 0.8), "{share}");
    }

    #[test]
    fn empty_reads_are_dropped_before_the_vote() {
        let reads = [RawRead::default(), read("AB", &[0.6, 1.0])];
        let (_, share) = run(&reads);
        assert!(close(share, 0.8), "{share}");
        assert_eq!(consensus_kept(&reads).map(|c| c.2), Some(1));
    }
}
