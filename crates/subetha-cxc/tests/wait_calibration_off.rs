//! A process that turns its wait calibration off starts none. Its own test
//! binary, since the switch holds for the whole process.

use subetha_cxc::wait_calibration::{report, start, State};

#[test]
fn a_process_that_turns_calibration_off_starts_none() {
    subetha_cxc::wait_active::turn_off_wait_calibration();
    start();
    assert_eq!(report().state, State::Off, "calibration stays off after start");
}
