//! Estimate admission runs before any hold item is mutated.
mod common;
use common::Sandbox;
#[test]
fn missing_estimate_is_an_actionable_error_before_state_access() {
    let sandbox=Sandbox::new();
    let output=sandbox.run(&["hold","add","absent","--for","none","--label","worker"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("agentpace estimate-run"));
    let output=sandbox.run(&["hold","add","absent","--for","none","--label","worker","--no-estimate"," "]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("nonempty reason"));
}
