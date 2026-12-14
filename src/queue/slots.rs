//! Whole-or-nothing files on storage without an atomic replace (the origin's private file system).
//! A file is written in turn to two slots, each framed with a header naming its sequence number and
//! length; a reader takes the newest slot whose contents are all there. A failed write is retried in
//! the same slot, so the other keeps the latest whole file.

/// The slot file for the write numbered `seq`.
pub(crate) fn slot_name(name: &str, seq: u64) -> String {
    format!("{name}.{}", if seq & 1 == 0 { "a" } else { "b" })
}

/// Both slot files of `name`.
pub(crate) fn slot_names(name: &str) -> [String; 2] {
    [slot_name(name, 0), slot_name(name, 1)]
}

const MAGIC: &str = "dcl-state";

/// `contents` framed for the write numbered `seq`.
pub(crate) fn frame(seq: u64, contents: &[u8]) -> Vec<u8> {
    let mut framed = format!("{MAGIC} {seq} {}\n", contents.len()).into_bytes();
    framed.extend_from_slice(contents);
    framed
}

/// The sequence number and contents of a slot, when all of it is there.
fn unframe(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let newline = bytes.iter().position(|&b| b == b'\n')?;
    let header = std::str::from_utf8(&bytes[..newline]).ok()?;
    let mut fields = header.split(' ');
    if fields.next()? != MAGIC {
        return None;
    }
    let seq = fields.next()?.parse().ok()?;
    let len: usize = fields.next()?.parse().ok()?;
    let contents = &bytes[newline + 1..];
    (fields.next().is_none() && contents.len() == len).then_some((seq, contents))
}

/// The whole slots among `slots` whose contents are text, newest first, with their sequence numbers.
fn whole(slots: &[Vec<u8>]) -> Vec<(u64, String)> {
    let mut whole: Vec<(u64, String)> = slots
        .iter()
        .filter_map(|bytes| unframe(bytes))
        .filter_map(|(seq, contents)| Some((seq, String::from_utf8(contents.to_vec()).ok()?)))
        .collect();
    whole.sort_by_key(|(seq, _)| std::cmp::Reverse(*seq));
    whole
}

/// The newest whole slot that `read` accepts, with the sequence number the next write follows:
/// that slot's, so the next write replaces a newer slot `read` refused rather than the one read.
/// With none accepted, `None` and the highest sequence number (0 with no whole slot).
pub(crate) fn newest_readable<T>(
    slots: &[Vec<u8>],
    read: impl Fn(&str) -> Option<T>,
) -> (u64, Option<T>) {
    let whole = whole(slots);
    let highest = whole.first().map_or(0, |(seq, _)| *seq);
    whole
        .iter()
        .find_map(|(seq, contents)| Some((*seq, Some(read(contents)?))))
        .unwrap_or((highest, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn any(contents: &str) -> Option<String> {
        Some(contents.to_owned())
    }

    // The newest whole slot wins; one cut short, even inside a multi-byte character, is passed
    // over for the one before it.
    #[test]
    fn the_newest_whole_slot_wins() {
        let older = frame(4, "[\"plaza\"]".as_bytes());
        let newer = frame(5, "[\"café\"]".as_bytes());
        assert_eq!(
            newest_readable(&[older.clone(), newer.clone()], any),
            (5, Some("[\"café\"]".into()))
        );
        let cut = newer[..newer.len() - 3].to_vec();
        assert!(std::str::from_utf8(&cut).is_err());
        assert_eq!(
            newest_readable(&[cut, older], any),
            (4, Some("[\"plaza\"]".into()))
        );
        assert_eq!(newest_readable(&[b"not a slot".to_vec()], any), (0, None));
        assert_eq!(newest_readable(&[], any), (0, None));
    }

    // A newer whole slot that does not read gives way to the older one, and the next write
    // replaces the newer one, keeping the copy that was read.
    #[test]
    fn a_slot_that_does_not_read_gives_way_to_the_older_one() {
        let read = |contents: &str| (contents != "bad").then(|| contents.to_owned());
        let (seq, contents) = newest_readable(&[frame(5, b"good"), frame(6, b"bad")], read);
        assert_eq!((seq, contents), (5, Some("good".into())));
        assert_eq!(slot_name("q", seq + 1), slot_name("q", 6));
        assert_eq!(
            newest_readable(&[frame(5, b"bad"), frame(6, b"bad")], read),
            (6, None)
        );
    }

    // The next write goes to the slot the latest whole write did not use.
    #[test]
    fn consecutive_writes_alternate_slots() {
        assert_ne!(slot_name("q", 5), slot_name("q", 6));
        assert_eq!(slot_name("q", 6), slot_name("q", 8));
        assert_eq!(slot_names("q"), [slot_name("q", 0), slot_name("q", 1)]);
    }

    // A whole slot that is not text is passed over like a cut one.
    #[test]
    fn a_slot_that_is_not_text_is_passed_over() {
        let older = frame(1, b"[]");
        assert_eq!(
            newest_readable(&[older, frame(2, &[b'[', 0xff, b']'])], any),
            (1, Some("[]".into()))
        );
    }
}
