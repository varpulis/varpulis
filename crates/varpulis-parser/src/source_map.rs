//! Positions in rewritten source, traced back to the text the user wrote.
//!
//! Before the grammar runs, the parser rewrites its input twice: top-level
//! `for` loops are expanded ([`crate::expand`]) and indentation becomes
//! explicit block markers ([`crate::indent`]). Both rewrites move bytes, so a
//! position pest reports is a position in the rewritten text. An
//! [`OffsetMap`] records, for every byte a rewrite writes, where it came from;
//! a [`SourceMap`] chains the maps of successive rewrites. Every span and
//! error position goes through one before a caller sees it.

use varpulis_core::Span;

/// One stretch of rewritten text and the stretch of input it stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Run {
    /// Start in the rewritten text.
    out: usize,
    /// Length in the rewritten text.
    out_len: usize,
    /// Start in the input.
    src: usize,
    /// Length in the input.
    src_len: usize,
    /// The bytes are a verbatim copy (`out_len == src_len`): a position
    /// inside maps byte for byte. Otherwise the run stands for its input
    /// stretch as a whole: positions inside map to its start.
    exact: bool,
    /// Where a span ending inside or right after an inexact run ends in the
    /// input. `src + src_len` except for a block-closing marker, whose
    /// start is the next line's code and whose end is the closed block's.
    end: usize,
}

/// Maps positions in one rewrite's output back to its input.
///
/// Built while the output is written: every byte appended to the output is
/// recorded either as a verbatim copy ([`OffsetMap::copy`]) or as text that
/// stands for some stretch of the input ([`OffsetMap::stand_in`]), so the
/// runs cover the output without gaps.
#[derive(Debug, Clone, Default)]
pub(crate) struct OffsetMap {
    runs: Vec<Run>,
    out_len: usize,
    src_len: usize,
    /// The stretches of the output that are one copy of a declaration
    /// loop's body, each for one value of its variable, in order.
    passes: Vec<(usize, usize)>,
}

impl OffsetMap {
    /// An empty map for an input of `src_len` bytes.
    pub(crate) fn new(src_len: usize) -> Self {
        Self {
            runs: Vec::new(),
            out_len: 0,
            src_len,
            passes: Vec::new(),
        }
    }

    /// The output from `start` to its end so far is one copy of a
    /// declaration loop's body, for one value of its variable.
    pub(crate) fn pass_from(&mut self, start: usize) {
        self.passes.push((start, self.out_len));
    }

    /// The bytes the map takes, counted as on a 64-bit machine on any
    /// machine, so that what is bounded by them is the same everywhere.
    pub(crate) fn size(&self) -> usize {
        const RUN: usize = 48;
        const PASS: usize = 16;
        #[cfg(target_pointer_width = "64")]
        const _: () = assert!(
            size_of::<Run>() == RUN && size_of::<(usize, usize)>() == PASS,
            "a run or a copy takes other than what is counted"
        );
        self.runs.len() * RUN + self.passes.len() * PASS
    }

    /// The copy of a loop's body that holds `pos`, a position in the output.
    fn pass_holding(&self, pos: usize) -> Option<(usize, usize)> {
        let after = self.passes.partition_point(|&(start, _)| start <= pos);
        let pass = *self.passes.get(after.checked_sub(1)?)?;
        (pos < pass.1).then_some(pass)
    }

    /// `len` bytes of output copied verbatim from the input at `src`.
    pub(crate) fn copy(&mut self, src: usize, len: usize) {
        if len == 0 {
            return;
        }
        if let Some(last) = self.runs.last_mut() {
            if last.exact && last.src + last.src_len == src {
                last.out_len += len;
                last.src_len += len;
                last.end += len;
                self.out_len += len;
                return;
            }
        }
        self.push(Run {
            out: self.out_len,
            out_len: len,
            src,
            src_len: len,
            exact: true,
            end: src + len,
        });
    }

    /// `out_len` bytes of output that stand for `src_len` bytes of input at
    /// `src`: a block marker (`src_len` 0), a substituted loop variable, a
    /// line terminator written differently.
    pub(crate) fn stand_in(&mut self, out_len: usize, src: usize, src_len: usize) {
        self.stand_in_ending(out_len, src, src_len, src + src_len);
    }

    /// [`OffsetMap::stand_in`] for text that starts at `src` but closes
    /// something that ended at `end`: a span reaching past it ends at `end`.
    ///
    /// A block-closing marker sits before the first token after the block,
    /// past any blank and comment lines. An error found at the marker
    /// belongs to that token; a statement ending with the marker ends where
    /// the block's code does.
    pub(crate) fn stand_in_ending(
        &mut self,
        out_len: usize,
        src: usize,
        src_len: usize,
        end: usize,
    ) {
        if out_len == 0 {
            return;
        }
        self.push(Run {
            out: self.out_len,
            out_len,
            src,
            src_len,
            exact: false,
            end,
        });
    }

    fn push(&mut self, run: Run) {
        self.out_len += run.out_len;
        self.runs.push(run);
    }

    /// Length of the output recorded so far.
    #[cfg(test)]
    pub(crate) fn out_len(&self) -> usize {
        self.out_len
    }

    /// The input position a position in the output starts at.
    pub(crate) fn start(&self, pos: usize) -> usize {
        if pos >= self.out_len {
            return self.src_len;
        }
        // The run holding `pos`: the last one starting at or before it.
        let i = self.runs.partition_point(|r| r.out <= pos) - 1;
        let r = self.runs[i];
        if r.exact {
            r.src + (pos - r.out)
        } else {
            r.src
        }
    }

    /// The input position an exclusive end position in the output maps to.
    pub(crate) fn end(&self, pos: usize) -> usize {
        if pos == 0 {
            return self.start(0);
        }
        if pos > self.out_len {
            return self.src_len;
        }
        // The run holding the byte just before `pos`.
        let i = self.runs.partition_point(|r| r.out < pos) - 1;
        let r = self.runs[i];
        if r.exact {
            r.src + (pos - r.out)
        } else {
            r.end
        }
    }
}

/// The part of a declaration loop that is between two places.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoopEdge {
    /// A copy of its body starts between them, or would with a value.
    Starts,
    /// The first is in a copy of its body, and the second after the loop.
    Ends,
}

/// The maps of successive rewrites, the last rewrite first.
#[derive(Debug, Clone, Default)]
pub(crate) struct SourceMap {
    stages: Vec<OffsetMap>,
}

impl SourceMap {
    /// Add the map of a rewrite applied to the output of the ones already
    /// here.
    pub(crate) fn then(&mut self, map: OffsetMap) {
        self.stages.insert(0, map);
    }

    /// The position in the original source that a position in the final
    /// rewritten text starts at.
    pub(crate) fn position(&self, pos: usize) -> usize {
        self.stages.iter().fold(pos, |p, m| m.start(p))
    }

    /// Whether `other` is in the innermost copy of a loop's body that holds
    /// `pos`, both positions in the final rewritten text; true when no copy
    /// holds `pos`. A loop inside a loop's body is expanded by a later
    /// rewrite, so the first copy found, the last rewrite first, is the
    /// innermost.
    pub(crate) fn pass_holds(&self, pos: usize, other: usize) -> bool {
        let (mut pos, mut other) = (pos, other);
        for m in &self.stages {
            if let Some((start, end)) = m.pass_holding(pos) {
                return (start..end).contains(&other);
            }
            pos = m.start(pos);
            other = m.start(other);
        }
        true
    }

    /// Whether a declaration loop's body was copied, or written for no value.
    pub(crate) fn has_loops(&self) -> bool {
        self.stages.iter().any(|m| !m.passes.is_empty())
    }

    /// What of a declaration loop is between `from` and `to`, two places in the
    /// final rewritten text, in order: `None` when both are in one copy of its
    /// body or both on one side of the loop, for every loop.
    pub(crate) fn loop_between(&self, from: usize, to: usize) -> Option<LoopEdge> {
        let (mut from, mut to) = (from, to);
        for m in &self.stages {
            // The copies that start before a place, and whether the last of
            // them holds it.
            let stands = |pos| {
                let before = m.passes.partition_point(|&(start, _)| start <= pos);
                (before, m.pass_holding(pos).is_some())
            };
            let (first, second) = (stands(from), stands(to));
            if first != second {
                return Some(match (first.1, second.1) {
                    (true, false) => LoopEdge::Ends,
                    _ => LoopEdge::Starts,
                });
            }
            (from, to) = (m.start(from), m.start(to));
        }
        None
    }

    /// A span of the final rewritten text, as a span of the original source.
    ///
    /// The span of a statement goes on to the next one, past the blanks and
    /// the comments between them. That of the last statement in a copy of a
    /// loop's body stops where the copy does: what the next copy begins with
    /// is above the statement in the source.
    pub(crate) fn span(&self, span: Span) -> Span {
        let (mut start, mut end) = (span.start, span.end.max(span.start));
        if start == end {
            let at = self.position(start);
            return Span::new(at, at);
        }
        for m in &self.stages {
            if let Some((_, copy_end)) = m.pass_holding(start) {
                end = end.min(copy_end);
            }
            start = m.start(start);
            end = m.end(end);
        }
        Span::new(start, end.max(start))
    }
}

/// Where the program starts in `source`: after the byte order mark, for one
/// that an editor writes a mark before.
pub(crate) fn first_line_start(source: &str) -> usize {
    let mark = '\u{feff}';
    if source.starts_with(mark) {
        mark.len_utf8()
    } else {
        0
    }
}

/// The lines of `source` the way [`str::lines`] splits them, with where each
/// starts and how many bytes its terminator takes (0 for a last line without
/// one, 1 for `\n`, 2 for `\r\n`). A byte order mark is in none.
pub(crate) fn lines_with_offsets(source: &str) -> impl Iterator<Item = (usize, &str, usize)> {
    let mut at = first_line_start(source);
    std::iter::from_fn(move || {
        if at >= source.len() {
            return None;
        }
        let start = at;
        let rest = &source[start..];
        let (line, terminator) = match rest.find('\n') {
            Some(nl) => match rest[..nl].strip_suffix('\r') {
                Some(line) => (line, 2),
                None => (&rest[..nl], 1),
            },
            None => (rest, 0),
        };
        at = start + line.len() + terminator;
        Some((start, line, terminator))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_match_str_lines() {
        for s in [
            "",
            "a",
            "a\n",
            "a\r\nb",
            "a\r\n\r\nb\r\n",
            "\n\n",
            "a\rb\n",
            "x\r",
            "é\n€\r\n💶",
        ] {
            let ours: Vec<&str> = lines_with_offsets(s).map(|(_, l, _)| l).collect();
            let std: Vec<&str> = s.lines().collect();
            assert_eq!(ours, std, "{s:?}");
            for (start, line, _) in lines_with_offsets(s) {
                assert_eq!(&s[start..start + line.len()], line);
            }
        }
    }

    #[test]
    fn copies_map_byte_for_byte_and_stand_ins_to_their_input() {
        // input:  "  ab\r\n"    output: "«I»ab\n"
        let mut m = OffsetMap::new(6);
        m.stand_in(3, 2, 0); // marker for the indentation
        m.copy(2, 2); // "ab"
        m.stand_in(1, 4, 2); // "\n" for "\r\n"
        assert_eq!(m.out_len(), 6);
        assert_eq!(m.start(0), 2);
        assert_eq!(m.start(2), 2);
        assert_eq!(m.start(3), 2);
        assert_eq!(m.start(4), 3);
        assert_eq!(m.start(5), 4);
        assert_eq!(m.start(6), 6);
        assert_eq!(m.end(5), 4);
        assert_eq!(m.end(6), 6);
        assert_eq!(m.end(3), 2);
    }

    #[test]
    fn a_closing_marker_starts_after_and_ends_before_the_gap() {
        // input:  "  a\n\nb"    output: "a\n\n«D»b"
        let mut m = OffsetMap::new(6);
        m.copy(2, 2); // "a\n"
        m.copy(4, 1); // "\n"
        m.stand_in_ending(3, 5, 0, 3); // closes the block ending after "a"
        m.copy(5, 1); // "b"
                      // An error at the marker is at "b"; a span ending with it ends at "a".
        assert_eq!(m.start(3), 5);
        assert_eq!(m.end(6), 3);
        assert_eq!(m.end(7), 6);
    }

    #[test]
    fn chained_maps_apply_the_last_rewrite_first() {
        // first rewrite drops one leading byte, second drops one more
        let mut a = OffsetMap::new(4);
        a.copy(1, 3);
        let mut b = OffsetMap::new(3);
        b.copy(1, 2);
        let mut map = SourceMap::default();
        map.then(a);
        map.then(b);
        assert_eq!(map.position(0), 2);
        assert_eq!(map.span(Span::new(0, 2)), Span::new(2, 4));
    }
}
