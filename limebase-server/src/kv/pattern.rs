//! Redis channels are byte strings. Compile glob character classes once at subscribe time.
pub(super) struct Pattern(Vec<Token>);

enum Token {
    Byte(u8),
    Any,
    Star,
    Class {
        negated: bool,
        ranges: Vec<(u8, u8)>,
    },
}

impl Pattern {
    pub(super) fn new(pattern: &[u8]) -> Self {
        let mut tokens = Vec::new();
        let mut input = pattern.iter().copied().peekable();
        while let Some(byte) = input.next() {
            tokens.push(match byte {
                b'*' if matches!(tokens.last(), Some(Token::Star)) => continue,
                b'*' => Token::Star,
                b'?' => Token::Any,
                b'\\' => Token::Byte(input.next().unwrap_or(byte)),
                b'[' => {
                    let negated = input.next_if_eq(&b'^').is_some();
                    let mut ranges = Vec::new();
                    while let Some(first) = input.next() {
                        if first == b']' {
                            break;
                        }
                        let first = if first == b'\\' {
                            input.next().unwrap_or(first)
                        } else {
                            first
                        };
                        let mut last = first;
                        if input.peek() == Some(&b'-') {
                            let mut ahead = input.clone();
                            ahead.next();
                            if let Some(end) = ahead.next().filter(|v| *v != b']') {
                                last = end;
                                input = ahead;
                            }
                        }
                        ranges.push((first.min(last), first.max(last)));
                    }
                    Token::Class { negated, ranges }
                }
                literal => Token::Byte(literal),
            });
        }
        Self(tokens)
    }

    pub(super) fn matches(&self, channel: &[u8]) -> bool {
        let (mut i, mut j) = (0, 0);
        let mut star = None;
        while j < channel.len() {
            let matched = match self.0.get(i) {
                Some(Token::Star) => {
                    i += 1;
                    star = Some((i, j));
                    continue;
                }
                Some(Token::Any) => true,
                Some(Token::Byte(b)) => *b == channel[j],
                Some(Token::Class { negated, ranges }) => {
                    ranges.iter().any(|(a, b)| (*a..=*b).contains(&channel[j])) != *negated
                }
                None => false,
            };
            if matched {
                i += 1;
                j += 1;
            } else if let Some((after, start)) = star {
                j = start + 1;
                i = after;
                star = Some((after, j));
            } else {
                return false;
            }
        }
        self.0[i..].iter().all(|t| matches!(t, Token::Star))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn redis_patterns_match_binary_channels() {
        for (pattern, channel, yes) in [
            (&b"job:*:?"[..], &b"job:a:\xff"[..], true),
            (b"a*ab", b"aaab", true),
            (b"task:[^0-9]", b"task:9", false),
            (b"task:[abc]", b"task:b", true),
            (b"a\\*", b"a*", true),
            (b"*", b"", true),
            (b"a?b", b"ab", false),
        ] {
            assert_eq!(Pattern::new(pattern).matches(channel), yes);
        }
    }
}
