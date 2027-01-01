//! Token-scrubbing HTTP VCR recorder, secret leak scanner, and strict wire-shape
//! conformance replayer for `sqlhouse-local`.

pub mod capture;
pub mod cassette;
pub mod diff;
pub mod error;
pub mod scrub;

pub use capture::{replay_fixtures, run_live_capture, CaptureOptions, CaptureReport};
pub use cassette::{VcrCase, VcrCassette, VcrRequest, VcrResponse};
pub use diff::{compare_case_response, DiffMismatch};
pub use error::VcrError;
pub use scrub::{
    audit_dir, audit_text, scrub_cassette, scrub_headers, scrub_json, scrub_string, LeakFinding,
    ScrubContext,
};
