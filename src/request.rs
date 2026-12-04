//! Tracks how far each generation request has progressed.

/// A request and the number of tokens it has generated.
pub struct Request {
    /// Identifies this request.
    pub id: u64,
    /// The number of tokens this request should generate.
    max_tokens: usize,
    /// The number of tokens generated so far.
    generated_tokens: usize,
}

impl Request {
    /// Creates a request with no generated tokens.
    pub fn new(id: u64, max_tokens: usize) -> Self {
        Self {
            id,
            max_tokens,
            generated_tokens: 0,
        }
    }

    /// Returns true once the request has generated all its tokens.
    pub fn is_finished(&self) -> bool {
        self.generated_tokens >= self.max_tokens
    }

    /// Generates one simulated token unless the request is already finished.
    pub fn step(&mut self) {
        if !self.is_finished() {
            self.generated_tokens += 1;
        }
    }

    /// Returns the number of tokens generated so far.
    pub fn generated_tokens(&self) -> usize {
        self.generated_tokens
    }

    /// Returns the number of tokens the request should generate.
    pub fn max_tokens(&self) -> usize {
        self.max_tokens
    }
}

#[cfg(test)]
mod tests {
    use super::Request;

    #[test]
    fn request_finishes_after_max_tokens() {
        let mut request = Request::new(1, 2);

        assert_eq!(request.generated_tokens(), 0);
        assert!(!request.is_finished());

        request.step();
        assert_eq!(request.generated_tokens(), 1);
        assert!(!request.is_finished());

        request.step();
        assert_eq!(request.generated_tokens(), 2);
        assert!(request.is_finished());

        request.step();
        assert_eq!(request.generated_tokens(), 2);
    }

    #[test]
    fn zero_token_request_is_already_finished() {
        let mut request = Request::new(1, 0);

        assert!(request.is_finished());

        request.step();
        assert_eq!(request.generated_tokens(), 0);
    }
}
