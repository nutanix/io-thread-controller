// SPDX-License-Identifier: BSD-3-Clause
// Copyright (c) 2026 Nutanix, Inc.
//
// Author: Thanos Makatos <thanos.makatos@nutanix.com>

//! Threshold engine: size a worker pool to carry the observed CPU load.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tracing::{debug, info};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    config::{ConfigError, PollConverter, deserialize_percent, serialize_percent},
    engines::{
        AppliedOutcome, EngineError, EngineRegistration, EngineTickContext, ScaleAction,
        ScalingEngine,
    },
    instance::Instance,
    util::Path,
};

/// Registry and configuration name of the threshold engine.
pub const ENGINE_NAME: &str = "threshold";

fn build_threshold_engine(
    dir: &Path,
    durations: &mut PollConverter,
) -> Result<Box<dyn ScalingEngine>, EngineError> {
    Ok(Box::new(ThresholdEngine::from_config_dir(dir, durations)?))
}

#[linkme::distributed_slice(super::ENGINES)]
static THRESHOLD_ENGINE: EngineRegistration = EngineRegistration {
    name: ENGINE_NAME,
    build: build_threshold_engine,
};

/// Scale, sustain, and post-action validation settings.
///
/// Every duration must be a multiple of the controller poll period.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThresholdConfig {
    /// Average per-worker CPU percent above which another worker is proposed.
    #[serde(
        default = "default_scale_up_threshold",
        rename = "scale_up_threshold_percent",
        deserialize_with = "deserialize_percent",
        serialize_with = "serialize_percent"
    )]
    pub scale_up_threshold: f64,
    /// Seconds scale-down must stay eligible before it is proposed.
    #[serde(default = "default_scale_down_sustain_secs")]
    pub scale_down_sustain_secs: u64,
    /// Maximum number of threads than can be reduced in a scale down operation.
    /// 0 means unlimited.
    #[serde(default = "default_max_scale_down_step")]
    pub max_scale_down_step: u32,
    /// Minimum IOPS gain required after scale-up; zero disables validation.
    #[serde(
        default = "default_scale_up_min_gain",
        rename = "scale_up_min_gain_percent",
        deserialize_with = "deserialize_percent",
        serialize_with = "serialize_percent"
    )]
    pub scale_up_min_gain: f64,
    /// Maximum tolerated IOPS loss after scale-down; zero disables validation.
    #[serde(
        default = "default_scale_down_revert_drop",
        rename = "scale_down_revert_drop_percent",
        deserialize_with = "deserialize_percent",
        serialize_with = "serialize_percent"
    )]
    pub scale_down_revert_drop: f64,
    /// Seconds to sample after a successful action before validating it.
    #[serde(default = "default_scale_validation_delay_secs")]
    pub scale_validation_delay_secs: u64,
    /// Additional validation seconds per target thread after a scale action.
    #[serde(default)]
    pub scale_validation_delay_per_thread_secs: u64,
    /// Suppress scale-up after the VM's cgroup reports new throttled CPU time.
    #[serde(default = "default_true")]
    pub block_scale_up_when_cgroup_throttled: bool,
    /// Seconds after a failed scale-up revert during which metrics are
    /// ignored.
    #[serde(default = "default_post_revert_up_grace_secs")]
    pub post_revert_up_grace_secs: u64,
    /// Seconds after grace spent measuring a settled baseline while scale-up
    /// is still blocked.
    #[serde(default = "default_post_revert_up_recovery_secs")]
    pub post_revert_up_recovery_secs: u64,
    /// Cap in seconds on the post-revert hold (grace plus recovery), which
    /// doubles with each consecutive failed scale-up. Zero disables the
    /// backoff.
    #[serde(default = "default_post_revert_up_backoff_max_secs")]
    pub post_revert_up_backoff_max_secs: u64,
    /// Cap in seconds on the low-utilisation time required before scale-down,
    /// which doubles with each consecutive failed scale-down. Zero disables
    /// the backoff.
    #[serde(default = "default_scale_down_backoff_max_secs")]
    pub scale_down_backoff_max_secs: u64,
}

/// [`ThresholdConfig`] durations converted to controller polls.
#[derive(Debug, Clone, Copy)]
struct ThresholdPolls {
    scale_down_sustain: u32,
    scale_validation_delay: u32,
    scale_validation_delay_per_thread: u32,
    post_revert_up_grace: u32,
    post_revert_up_recovery: u32,
    post_revert_up_backoff_max: u32,
    scale_down_backoff_max: u32,
}

fn default_scale_up_threshold() -> f64 {
    0.95
}

fn default_scale_down_sustain_secs() -> u64 {
    30
}

fn default_max_scale_down_step() -> u32 {
    0
}

fn default_scale_up_min_gain() -> f64 {
    0.05
}
fn default_scale_down_revert_drop() -> f64 {
    0.05
}
fn default_scale_validation_delay_secs() -> u64 {
    20
}
fn default_true() -> bool {
    true
}
fn default_post_revert_up_grace_secs() -> u64 {
    10
}
fn default_post_revert_up_recovery_secs() -> u64 {
    20
}
fn default_post_revert_up_backoff_max_secs() -> u64 {
    300
}
fn default_scale_down_backoff_max_secs() -> u64 {
    1200
}

/// `base` doubled `doublings` times, capped at `max` (never below `base`).
/// A zero `max` disables the backoff and returns `base`.
fn backoff_polls(base: u32, doublings: u32, max: u32) -> u32 {
    if max == 0 {
        return base;
    }
    base.saturating_mul(2u32.saturating_pow(doublings))
        .min(max.max(base))
}

impl Default for ThresholdConfig {
    fn default() -> Self {
        Self {
            scale_up_threshold: default_scale_up_threshold(),
            scale_down_sustain_secs: default_scale_down_sustain_secs(),
            max_scale_down_step: default_max_scale_down_step(),
            scale_up_min_gain: default_scale_up_min_gain(),
            scale_down_revert_drop: default_scale_down_revert_drop(),
            scale_validation_delay_secs: default_scale_validation_delay_secs(),
            scale_validation_delay_per_thread_secs: 0,
            block_scale_up_when_cgroup_throttled: true,
            post_revert_up_grace_secs: default_post_revert_up_grace_secs(),
            post_revert_up_recovery_secs: default_post_revert_up_recovery_secs(),
            post_revert_up_backoff_max_secs: default_post_revert_up_backoff_max_secs(),
            scale_down_backoff_max_secs: default_scale_down_backoff_max_secs(),
        }
    }
}

impl ThresholdConfig {
    /// Reject unusable percentages and thread limits.
    fn validate(&self) -> Result<(), ConfigError> {
        if !(self.scale_up_threshold.is_finite()
            && self.scale_up_threshold > 0.0
            && self.scale_up_threshold <= 1.0)
        {
            return Err(ConfigError::InvalidValue(
                "scale_up_threshold_percent must be in (0, 100]".to_string(),
            ));
        }
        if !(self.scale_up_min_gain.is_finite() && (0.0..=1.0).contains(&self.scale_up_min_gain)) {
            return Err(ConfigError::InvalidValue(
                "scale_up_min_gain_percent must be in [0, 100]".to_string(),
            ));
        }
        if !(self.scale_down_revert_drop.is_finite()
            && (0.0..=1.0).contains(&self.scale_down_revert_drop))
        {
            return Err(ConfigError::InvalidValue(
                "scale_down_revert_drop_percent must be in [0, 100]".to_string(),
            ));
        }
        Ok(())
    }

    /// Convert every duration to polls, rounding durations up in place when
    /// `converter` allows it.
    fn resolve_polls(&mut self, converter: &mut PollConverter) -> ThresholdPolls {
        ThresholdPolls {
            scale_down_sustain: converter
                .polls("scale_down_sustain_secs", &mut self.scale_down_sustain_secs),
            scale_validation_delay: converter.polls(
                "scale_validation_delay_secs",
                &mut self.scale_validation_delay_secs,
            ),
            scale_validation_delay_per_thread: converter.polls(
                "scale_validation_delay_per_thread_secs",
                &mut self.scale_validation_delay_per_thread_secs,
            ),
            post_revert_up_grace: converter.polls(
                "post_revert_up_grace_secs",
                &mut self.post_revert_up_grace_secs,
            ),
            post_revert_up_recovery: converter.polls(
                "post_revert_up_recovery_secs",
                &mut self.post_revert_up_recovery_secs,
            ),
            post_revert_up_backoff_max: converter.polls(
                "post_revert_up_backoff_max_secs",
                &mut self.post_revert_up_backoff_max_secs,
            ),
            scale_down_backoff_max: converter.polls(
                "scale_down_backoff_max_secs",
                &mut self.scale_down_backoff_max_secs,
            ),
        }
    }
}

/// One successful action waiting for post-action IOPS validation.
#[derive(Debug, Clone, Copy)]
struct PendingValidation {
    /// Action whose performance effect is being checked.
    action: ScaleAction,
    /// Worker count to restore after a regression.
    baseline_thread_count: u32,
    /// IOPS observed during the pre-scale baseline window.
    baseline_iops: u64,
    /// Start IO count and time of validation window.
    validation_start: IoSample,
    /// Complete observations still required before evaluation.
    polls_remaining: u32,
}

/// Start of an IOPS-rate measurement window.
#[derive(Debug, Clone, Copy)]
struct IoSample {
    io_count: u64,
    at: Instant,
}

/// Hold that blocks scale-up after a failed scale-up was reverted.
#[derive(Debug, Clone, Copy)]
enum PostRevertUpHold {
    /// Metrics ignored while the pool settles after the revert.
    Grace { polls_remaining: u32 },
    /// Scale-up still blocked while a settled baseline rate is measured.
    Recovery {
        polls_remaining: u32,
        window_start: IoSample,
    },
}
/// Per-VM counters owned by this engine.
#[derive(Clone)]
struct InstanceState {
    /// Original controller record retained so lifecycle-owned state can refer
    /// to the same VM without duplicating its identity or backend handle.
    // FIXME This is probably not needed. Only .evaluate() uses it, and that already takes
    // a &Arc<Instance>. It seems like this contradicts the controller owning inventory design.
    instance: Arc<Instance>,
    /// Number of consecutive polls eligible for scale-down.
    low_util_polls: u32,
    /// Successful action waiting for its performance validation sample.
    pending_validation: Option<PendingValidation>,
    /// Start of the post-settlement baseline window (after last validation).
    baseline_window_start: Option<IoSample>,
    /// Most recent baseline-window IOPS rate, refreshed each evaluate tick.
    current_baseline_iops: u64,
    /// After a failed scale-up revert, suppress further ups through grace then
    /// recovery while a settled baseline is established.
    post_revert_up_hold: Option<PostRevertUpHold>,
    /// Scale-ups reverted by validation since the last kept scale-up or
    /// applied scale-down.
    consecutive_failed_ups: u32,
    /// Scale-downs reverted by validation since the last kept scale-down or
    /// applied scale-up.
    consecutive_failed_downs: u32,
    /// Last SCSI generation seen for this VM. `None` until the first sample,
    /// which is stored and is not a reset.
    io_generation: Option<u64>,
}

impl InstanceState {
    /// Create lifecycle state for the exact controller instance.
    fn new(instance: Arc<Instance>) -> Self {
        Self {
            instance,
            low_util_polls: 0,
            pending_validation: None,
            baseline_window_start: None,
            current_baseline_iops: 0,
            post_revert_up_hold: None,
            consecutive_failed_ups: 0,
            consecutive_failed_downs: 0,
            io_generation: None,
        }
    }

    /// Retain the baseline needed to validate a completed scale action.
    fn start_validation(
        &mut self,
        action: ScaleAction,
        previous_thread_count: u32,
        baseline_iops: u64,
        validation_start: IoSample,
        polls_remaining: u32,
    ) {
        self.pending_validation = Some(PendingValidation {
            action,
            baseline_thread_count: previous_thread_count,
            baseline_iops,
            validation_start,
            polls_remaining,
        });
    }

    /// Begin a new baseline window after settlement (or a non-validated scale).
    fn reset_baseline_window(&mut self, start: IoSample) {
        debug!("{}", format!("reset baseline window to {:?}", start));
        self.baseline_window_start = Some(start);
        self.current_baseline_iops = 0;
    }

    /// Consume the evidence that led to an applied scale action.
    ///
    /// Only called once the controller accepted the action; a merely proposed
    /// or blocked action must retain the evidence accumulated by the sustain
    /// policy, and subsequent scaling must establish a fresh run.
    fn reset_after_applied(&mut self, action: ScaleAction) {
        match action {
            ScaleAction::Up(_) => self.consecutive_failed_downs = 0,
            ScaleAction::Down(_) => {
                self.post_revert_up_hold = None;
                self.consecutive_failed_ups = 0;
            }
            ScaleAction::None | ScaleAction::Revert(_) => return,
        }
        self.low_util_polls = 0;
    }

    /// Refresh the baseline-window IOPS rate ending at `end`.
    fn refresh_baseline_rate(&mut self, end: IoSample) -> u64 {
        let rate = match self.baseline_window_start {
            None => {
                self.baseline_window_start = Some(end);
                0
            }
            Some(start) => iops_rate(start, end),
        };
        self.current_baseline_iops = rate;
        rate
    }

    /// Start grace→recovery hold after a failed scale-up revert.
    fn begin_post_revert_up_hold(&mut self, grace_polls: u32) {
        self.baseline_window_start = None;
        self.current_baseline_iops = 0;
        self.post_revert_up_hold = Some(PostRevertUpHold::Grace {
            polls_remaining: grace_polls,
        });
    }

    /// Advance grace/recovery state. Returns true while scale-up must stay
    /// blocked.
    fn advance_post_revert_up_hold(&mut self, sample: IoSample, recovery_polls: u32) -> bool {
        let Some(hold) = self.post_revert_up_hold.take() else {
            return false;
        };
        match hold {
            PostRevertUpHold::Grace { polls_remaining } => {
                if polls_remaining > 0 {
                    self.post_revert_up_hold = Some(PostRevertUpHold::Grace {
                        polls_remaining: polls_remaining - 1,
                    });
                    return true;
                }
                // Grace finished: anchor the recovery baseline window.
                if recovery_polls == 0 {
                    self.reset_baseline_window(sample);
                    return false;
                }
                self.post_revert_up_hold = Some(PostRevertUpHold::Recovery {
                    polls_remaining: recovery_polls,
                    window_start: sample,
                });
                true
            }
            PostRevertUpHold::Recovery {
                polls_remaining,
                window_start,
            } => {
                let rate = iops_rate(window_start, sample);
                self.current_baseline_iops = rate;
                if polls_remaining > 1 {
                    self.post_revert_up_hold = Some(PostRevertUpHold::Recovery {
                        polls_remaining: polls_remaining - 1,
                        window_start,
                    });
                    return true;
                }
                // Final recovery sample: publish the window and allow scale-up.
                self.baseline_window_start = Some(window_start);
                self.current_baseline_iops = rate;
                false
            }
        }
    }

    /// Record a metric generation. A change drops I/O judgements that cross it.
    ///
    /// Returns whether this sample is within a new generation. If so, then the
    /// IOPS baseline is replaced with the new sample. Across the two
    /// generations, any post-scale validation is aborted early and the new
    /// thread count is kept.
    ///
    /// If the generation change happens while in a post-revert grace window,
    /// the baseline measurement is deferred; if within the post-revert
    /// measurement window, then the measurement period is started with the
    /// new baseline for a length of `recovery_polls`.
    fn record_io_generation(
        &mut self,
        generation: u64,
        sample: IoSample,
        recovery_polls: u32,
    ) -> bool {
        match self.io_generation {
            // Initialise the generation if there's isn't one.
            None => {
                self.io_generation = Some(generation);
                false
            }

            // Ignore if it's the same (common case).
            Some(previous) if previous == generation => false,

            // A new generation, record it.
            Some(_) => {
                self.io_generation = Some(generation);

                // Clear any pending validation. This means that a scale
                // operation under validation won't be validated and will be
                // kept. However, this isn't a clear pass: the failure streak is
                // not cleared. This unverified scale operation may be reverted
                // anyway in the next poll if needed.
                self.pending_validation = None;

                match self.post_revert_up_hold {
                    // Replace the post-revert up hold with the new one.
                    None => self.reset_baseline_window(sample),

                    Some(PostRevertUpHold::Recovery { .. }) => {
                        self.reset_baseline_window(sample);

                        // Restart recovery instead of simply continuing the
                        // previous one: I/O counts from this poll until the end
                        // of the recovery period can be lower if a disk was
                        // detached and its I/O counters were subtracted from
                        // the total I/O count. Since the starting and ending
                        // I/O counters are subtracted at the end of the
                        // recovery window to establish the baseline, the
                        // baseline can come out artificially low. The downside
                        // of resetting the recovery on each I/O generation
                        // changes is that if I/O generation changes at least
                        // once every recovery_polls the recovery will
                        // constantly reset and never converge. I/O generation
                        // changes (disk attach/detach) are extremenly
                        // infrequent events so this is probably fine.
                        self.post_revert_up_hold = Some(PostRevertUpHold::Recovery {
                            polls_remaining: recovery_polls,
                            window_start: sample,
                        });
                    }

                    // If we're in the grace period we're ignoring the baseline
                    // anyway, so we don't need to update anything.
                    Some(PostRevertUpHold::Grace { .. }) => {}
                }
                true
            }
        }
    }
}

/// Average ops/sec between two cumulative counter samples.
fn iops_rate(start: IoSample, end: IoSample) -> u64 {
    let Some(elapsed) = end.at.checked_duration_since(start.at) else {
        return 0;
    };
    let secs = elapsed.as_secs_f64();
    if secs <= 0.0 {
        return 0;
    }
    let delta = end.io_count.saturating_sub(start.io_count) as f64;
    (delta / secs).round() as u64
}

/// Scaling engine driven by CPU utilisation thresholds.
pub struct ThresholdEngine {
    cfg: ThresholdConfig,
    /// `cfg` durations in polls.
    polls: ThresholdPolls,
    poll_period: Duration,

    // TODO the controller already maintains this mapping, an alternative would
    // be for this engine to define a private type and keep a reference to
    // to InstanceState.
    state: Mutex<HashMap<String, InstanceState>>,
}

impl ThresholdEngine {
    /// Validate `cfg` and convert its durations to polls.
    ///
    /// The engine must not be used before `durations` finished without error.
    pub fn new(
        mut cfg: ThresholdConfig,
        durations: &mut PollConverter,
    ) -> Result<Self, ConfigError> {
        cfg.validate()?;
        let polls = cfg.resolve_polls(durations);
        Ok(Self {
            cfg,
            polls,
            poll_period: durations.period(),
            state: Mutex::new(HashMap::new()),
        })
    }

    /// Load `threshold.json`, falling back to built-in defaults when absent.
    pub fn from_config_dir(dir: &Path, durations: &mut PollConverter) -> Result<Self, EngineError> {
        let path = Path::new(&dir.join(format!("{ENGINE_NAME}.json")));
        // TODO TOCTOU, blindly load and return default if ENOENT
        let cfg: ThresholdConfig = if path.exists() {
            crate::config::load_json_with_includes(path)?
        } else {
            ThresholdConfig::default()
        };
        Ok(Self::new(cfg, durations)?)
    }

    /// Return the engine's effective configuration, with any rounded-up
    /// durations.
    pub fn config(&self) -> &ThresholdConfig {
        &self.cfg
    }

    /// Return the validation polls for an action's resulting thread count.
    fn validation_sample_polls(&self, target_thread_count: u32) -> u32 {
        self.polls.scale_validation_delay.saturating_add(
            self.polls
                .scale_validation_delay_per_thread
                .saturating_mul(target_thread_count),
        )
    }

    /// Threads needed to carry `total_load` at the scale-up threshold, at least
    /// one.
    ///
    /// This is `ceil(total_load / scale_up_threshold)`.
    fn threads_for_load(&self, total_load: f64) -> u32 {
        (total_load / self.cfg.scale_up_threshold)
            .ceil()
            .clamp(1.0, f64::from(u32::MAX)) as u32
    }

    /// Per-thread utilisation halfway inside the range that keeps
    /// `thread_count`.
    ///
    /// [`Self::threads_for_load`] is `ceil(util * thread_count /
    /// scale_up_threshold)`. That stays `thread_count` when `util` is above
    /// `(thread_count - 1) * scale_up_threshold / thread_count`. Scale-up needs
    /// `util` strictly above the scale-up threshold. The midpoint makes the
    /// ceiling's argument `thread_count - 0.5`.
    #[cfg(test)]
    fn holding_util(&self, thread_count: u32) -> f64 {
        let scale_up = self.cfg.scale_up_threshold;
        let threads = f64::from(thread_count.max(1));
        let above_scale_down = f64::from(thread_count.saturating_sub(1)) * scale_up / threads;
        (above_scale_down + scale_up) / 2.0
    }

    /// Calculate the smallest pool that keeps average load at the up threshold.
    fn scale_down_target(
        &self,
        per_thread_util: f64,
        thread_count: u32,
        min_thread_count: u32,
    ) -> u32 {
        let total_load = per_thread_util * f64::from(thread_count);
        let target = self.threads_for_load(total_load).max(min_thread_count);
        if target >= thread_count {
            return thread_count;
        }
        if self.cfg.max_scale_down_step == 0 {
            target
        } else {
            target.max(
                thread_count
                    .saturating_sub(self.cfg.max_scale_down_step)
                    .max(min_thread_count),
            )
        }
    }

    /// Validate a settled action and return its revert target on regression.
    fn validation_revert_target(
        &self,
        instance_id: &str,
        thread_count: u32,
        observed_iops: u64,
        per_thread_util: f64,
        pending: PendingValidation,
    ) -> Option<u32> {
        let (required_iops, failed) = match pending.action {
            ScaleAction::Up(_) => {
                let required = pending.baseline_iops as f64 * (1.0 + self.cfg.scale_up_min_gain);
                (
                    required,
                    self.cfg.scale_up_min_gain > 0.0
                        && pending.baseline_iops > 0
                        && (observed_iops as f64) < required,
                )
            }
            ScaleAction::Down(_) => {
                // Scale-down was driven by low util. If util is still low, an
                // IOPS collapse means demand left — keep the smaller pool.
                if per_thread_util <= self.cfg.scale_up_threshold {
                    return None;
                }
                let required =
                    pending.baseline_iops as f64 * (1.0 - self.cfg.scale_down_revert_drop);
                (
                    required,
                    self.cfg.scale_down_revert_drop > 0.0
                        && pending.baseline_iops > 0
                        && (observed_iops as f64) < required,
                )
            }
            ScaleAction::None | ScaleAction::Revert(_) => return None,
        };
        if !failed {
            return None;
        }
        log_performance_revert(
            instance_id,
            &pending.action.to_string(),
            thread_count,
            pending.baseline_thread_count,
            pending.baseline_iops,
            observed_iops,
            required_iops,
        );
        Some(pending.baseline_thread_count)
    }

    /// Grace polls for the post-revert hold after `failures` consecutive
    /// failed scale-ups. The backoff extends grace so the recovery baseline
    /// window keeps its configured length.
    fn post_revert_up_grace_polls(&self, failures: u32) -> u32 {
        let recovery = self.polls.post_revert_up_recovery;
        let hold = backoff_polls(
            self.polls.post_revert_up_grace.saturating_add(recovery),
            failures.saturating_sub(1),
            self.polls.post_revert_up_backoff_max,
        );
        hold.saturating_sub(recovery)
    }

    /// Low-utilisation polls required before scale-down after `failures`
    /// consecutive failed scale-downs.
    fn scale_down_sustain_polls(&self, failures: u32) -> u32 {
        backoff_polls(
            self.polls.scale_down_sustain,
            failures,
            self.polls.scale_down_backoff_max,
        )
    }

    /// Time until a post-scale IOPS sample is evaluated.
    fn validation_after(&self, target_thread_count: u32) -> Duration {
        // Countdown consumes the effective validation polls, then the next
        // tick performs the comparison.
        self.poll_period.saturating_mul(
            self.validation_sample_polls(target_thread_count)
                .saturating_add(1),
        )
    }
}

/// Announce why post-action validation is rolling a worker count back.
fn log_performance_revert(
    instance_id: &str,
    reverted_action: &str,
    thread_count: u32,
    target: u32,
    baseline_iops: u64,
    observed_iops: u64,
    required_iops: f64,
) {
    let observed_change_percent = if baseline_iops == 0 {
        0.0
    } else {
        (observed_iops as f64 - baseline_iops as f64) * 100.0 / baseline_iops as f64
    };
    info!(
        target: "engine",
        vm = %instance_id,
        action = "revert",
        reverted_action = %reverted_action,
        reason = "performance-validation-failed",
        baseline_iops,
        observed_iops,
        required_iops,
        observed_change_percent,
        thr = %format!("{thread_count}->{target}"),
        "performance validation failed; reverting previous scale"
    );
}

/// Emit one operator-visible scale-up decision with validation expectations.
fn log_scale_up_decision(
    instance: &Instance,
    per_thread_util: f64,
    thread_count: u32,
    target: u32,
    current_iops: u64,
    min_target_iops: u64,
    validation_after: Duration,
) {
    tracing::info!(
        target: "engine",
        event = "scale_up",
        vm = instance.to_string(),
        util = %format!("{:.2}%", per_thread_util * 100.0),
        thr = %format!("{thread_count}->{target}"),
        current_iops,
        min_target_iops,
        validation_after_secs = validation_after.as_secs(),
        "threshold scaling decision"
    );
}

/// Emit one operator-visible scale-down decision.
fn log_scale_down_decision(
    instance: &Instance,
    per_thread_util: f64,
    thread_count: u32,
    target: u32,
) {
    tracing::info!(
        target: "engine",
        event = "scale_down",
        vm = instance.to_string(),
        util = %format!("{:.2}%", per_thread_util * 100.0),
        thr = %format!("{thread_count}->{target}"),
        "threshold scaling decision"
    );
}

/// Announce that scale-up is held after a failed-up revert.
fn log_post_revert_up_hold(
    instance_id: &str,
    consecutive_failures: u32,
    grace_polls: u32,
    recovery_polls: u32,
) {
    tracing::info!(
        target: "engine",
        event = "post_revert_up_hold",
        vm = %instance_id,
        consecutive_failures,
        grace_polls,
        recovery_polls,
        "blocking scale-up after failed scale-up revert"
    );
}

/// Announce the sustain requirement for the next scale-down after a
/// failed-down revert.
fn log_scale_down_backoff(instance_id: &str, consecutive_failures: u32, sustain_polls: u32) {
    tracing::info!(
        target: "engine",
        event = "scale_down_backoff",
        vm = %instance_id,
        consecutive_failures,
        sustain_polls,
        "raising scale-down sustain after failed scale-down revert"
    );
}

#[async_trait]
impl ScalingEngine for ThresholdEngine {
    fn name(&self) -> &'static str {
        ENGINE_NAME
    }

    fn dump_config(&self) -> serde_json::Value {
        serde_json::to_value(&self.cfg).unwrap_or(serde_json::Value::Null)
    }

    async fn evaluate(&self, instance: &Arc<Instance>, context: &EngineTickContext) -> ScaleAction {
        let (per_thread_util, thread_count, io_count_total, io_generation, throttled_recently) = {
            let status = instance.status.read().await;
            let perf = status.perf.as_ref();
            (
                status.per_thread_util,
                status.thread_count,
                perf.map(|perf| perf.total_io_count()).unwrap_or(0),
                perf.map(|perf| perf.io_generation.unwrap_or(0))
                    .unwrap_or(0),
                status.throttled_usec_delta > 0,
            )
        };
        let down_target =
            self.scale_down_target(per_thread_util, thread_count, context.min_thread_count);
        let mut state = self.state.lock().await;
        let instance_state = state
            .entry(instance.id.clone())
            .or_insert_with(|| InstanceState::new(Arc::clone(instance)));

        let sample = IoSample {
            io_count: io_count_total,
            at: context.now,
        };

        if instance_state.record_io_generation(
            io_generation,
            sample,
            self.polls.post_revert_up_recovery,
        ) {
            if down_target < thread_count {
                instance_state.low_util_polls += 1;
            } else {
                instance_state.low_util_polls = 0;
            }

            // We must return early here for the following reasons:
            //
            // 1. a scale up/down may legitimately happen but we've just reset
            //    the baseline to 0 IOPS so the controller use this 0 IOPS as
            //    the baseline for validation, which is wrong.
            // 2. If the instance was establishing a new baseline after a failed
            //    scale up, record_io_generation() will have reset the recovery
            //    window but advance_post_revert_up_hold() will decrease the
            //    polls_remaining in this poll while it's supposed to do so in
            //    the next one (we'll do one less poll than expected if we don't
            //    return here). (We could add 1 to polls_remaining to account
            //    for the extra decrement, but we still have to return for case
            //    1.)
            //
            // If the instance was in the grace period after a reverted scale
            // up, by returning early we effectively give it one extra poll,
            // which is harmless. FIXME even though it's harmless it may make
            // reasoning trickier, considering fixing it.
            return ScaleAction::None;
        }

        if let Some(mut pending) = instance_state.pending_validation.take() {
            if pending.polls_remaining > 0 {
                pending.polls_remaining -= 1;
                instance_state.pending_validation = Some(pending);
                return ScaleAction::None;
            }
            let observed_iops = iops_rate(pending.validation_start, sample);
            let failed_up = matches!(pending.action, ScaleAction::Up(_));
            let revert_target = self.validation_revert_target(
                &instance_state.instance.id,
                thread_count,
                observed_iops,
                per_thread_util,
                pending,
            );
            // Whether retained or reverted, the next baseline excludes this
            // validation window. Defer further scaling until the new baseline
            // window has at least one full tick of samples.
            instance_state.reset_baseline_window(sample);
            let Some(target) = revert_target else {
                if failed_up {
                    instance_state.consecutive_failed_ups = 0;
                } else {
                    instance_state.consecutive_failed_downs = 0;
                }
                return ScaleAction::None;
            };
            if failed_up {
                instance_state.consecutive_failed_ups =
                    instance_state.consecutive_failed_ups.saturating_add(1);
                let failures = instance_state.consecutive_failed_ups;
                let grace_polls = self.post_revert_up_grace_polls(failures);
                instance_state.begin_post_revert_up_hold(grace_polls);
                log_post_revert_up_hold(
                    &instance.id,
                    failures,
                    grace_polls,
                    self.polls.post_revert_up_recovery,
                );
            } else {
                instance_state.consecutive_failed_downs =
                    instance_state.consecutive_failed_downs.saturating_add(1);
                let failures = instance_state.consecutive_failed_downs;
                log_scale_down_backoff(
                    &instance.id,
                    failures,
                    self.scale_down_sustain_polls(failures),
                );
            }
            return ScaleAction::Revert(target);
        }

        let block_scale_up =
            instance_state.advance_post_revert_up_hold(sample, self.polls.post_revert_up_recovery);
        // Grace ignores metrics; recovery updates the rate inside advance.
        // Once the hold ends (or if there was none), refresh the normal
        // baseline.
        if !block_scale_up {
            instance_state.refresh_baseline_rate(sample);
        }

        if down_target < thread_count {
            instance_state.low_util_polls += 1;
        } else {
            instance_state.low_util_polls = 0;
        }

        if !block_scale_up
            && thread_count < context.max_thread_count
            && per_thread_util > self.cfg.scale_up_threshold
        {
            if self.cfg.block_scale_up_when_cgroup_throttled && throttled_recently {
                tracing::info!(
                    target: "controller",
                    vm = %instance.id,
                    "scale-up suppressed by cgroup CPU throttling"
                );
                return ScaleAction::None;
            }
            // FIXME The min seems redundant given the thread count will always
            // be less than or equal to the max_thread_count here.
            let target = (thread_count + 1).min(context.max_thread_count);
            let current_iops = instance_state.current_baseline_iops;
            let (min_target_iops, validation_after) = if self.cfg.scale_up_min_gain > 0.0 {
                (
                    ((current_iops as f64) * (1.0 + self.cfg.scale_up_min_gain)).ceil() as u64,
                    self.validation_after(target),
                )
            } else {
                (current_iops, Duration::ZERO)
            };
            log_scale_up_decision(
                instance,
                per_thread_util,
                thread_count,
                target,
                current_iops,
                min_target_iops,
                validation_after,
            );
            return ScaleAction::Up(target);
        }

        if down_target < thread_count
            && instance_state.low_util_polls
                >= self.scale_down_sustain_polls(instance_state.consecutive_failed_downs)
        {
            let action = ScaleAction::Down(down_target);
            log_scale_down_decision(instance, per_thread_util, thread_count, down_target);
            action
        } else {
            ScaleAction::None
        }
    }

    async fn on_applied(&self, instance_id: &str, outcome: AppliedOutcome) {
        let (action, previous_thread_count, previous_io_count, applied_at) = match outcome {
            AppliedOutcome::Success {
                action,
                prev_thread_count,
                prev_io_count_total,
                applied_at,
            }
            | AppliedOutcome::DryRun {
                action,
                prev_thread_count,
                prev_io_count_total,
                applied_at,
            } => (action, prev_thread_count, prev_io_count_total, applied_at),
            AppliedOutcome::Blocked { .. } | AppliedOutcome::Failed { .. } => return,
        };
        let mut state = self.state.lock().await;
        let Some(instance_state) = state.get_mut(instance_id) else {
            return;
        };
        let applied = IoSample {
            io_count: previous_io_count,
            at: applied_at,
        };
        let validate = match action {
            ScaleAction::Up(_) => self.cfg.scale_up_min_gain > 0.0,
            ScaleAction::Down(_) => self.cfg.scale_down_revert_drop > 0.0,
            ScaleAction::None | ScaleAction::Revert(_) => return,
        };
        instance_state.reset_after_applied(action);
        if validate {
            instance_state.start_validation(
                action,
                previous_thread_count,
                instance_state.current_baseline_iops,
                applied,
                self.validation_sample_polls(action.target().unwrap_or(previous_thread_count)),
            );
        } else {
            instance_state.reset_baseline_window(applied);
        }
    }

    async fn on_instance_added(&self, instance: &Arc<Instance>) {
        let mut state = self.state.lock().await;
        state
            .entry(instance.id.clone())
            .or_insert_with(|| InstanceState::new(Arc::clone(instance)));
    }

    async fn on_instance_removed(&self, instance_id: &str) {
        self.state.lock().await.remove(instance_id);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Write},
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use async_trait::async_trait;
    use rstest::{fixture, rstest};
    use test_log::test;

    use super::{
        InstanceState, PostRevertUpHold, ThresholdConfig, ThresholdEngine, backoff_polls,
        log_performance_revert,
    };
    use crate::{
        backends::BackendClientError,
        config::PollPeriod,
        engines::{AppliedOutcome, EngineTickContext, ScaleAction, ScalingEngine},
        instance::{
            Instance, InstanceClient, InstancePerfSample, InstanceStatus, ThreadPoolSnapshot,
        },
        util::Path,
    };

    #[derive(Clone)]
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for BufferWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct SnapshotClient;

    #[async_trait]
    impl InstanceClient for SnapshotClient {
        async fn set_thread_count(&self, _count: u32) -> Result<(), BackendClientError> {
            Ok(())
        }

        async fn get_thread_pool_snapshot(&self) -> Result<ThreadPoolSnapshot, BackendClientError> {
            Ok(ThreadPoolSnapshot {
                thread_count: 1,
                vcpu_count: 8,
                perf: None,
                per_thread_util: Some(0.0),
            })
        }

        async fn close(&self) {}
    }

    #[fixture]
    async fn instance() -> Arc<Instance> {
        let instance = Arc::new(Instance::new(
            "vm-1".to_string(),
            Path::new(""),
            0,
            SnapshotClient,
        ));
        let mut status = instance.status.write().await;
        *status = InstanceStatus::default();
        status.perf = Some(InstancePerfSample::default());
        drop(status);
        instance
    }

    const POLL_SECS: u64 = 10;

    /// Return the seconds `count` polls span.
    fn polls(count: u64) -> u64 {
        POLL_SECS * count
    }

    /// Build an engine whose durations are converted with `round_up`.
    fn try_new_engine(cfg: ThresholdConfig, round_up: bool) -> Result<ThresholdEngine, String> {
        let mut durations = PollPeriod::new(POLL_SECS, round_up).converter();
        let engine = ThresholdEngine::new(cfg, &mut durations).map_err(|e| e.to_string())?;
        durations.finish().map_err(|e| e.to_string())?;
        Ok(engine)
    }

    fn new_engine(cfg: ThresholdConfig) -> ThresholdEngine {
        try_new_engine(cfg, false).unwrap()
    }

    fn context_at(now: Instant) -> EngineTickContext {
        EngineTickContext {
            now,
            ..EngineTickContext::default()
        }
    }

    /// Store the current thread count, per-thread CPU utilisation, and
    /// cumulative completed read count on `instance` for the next engine
    /// evaluation. Write and other I/O counts are remain the same. This
    /// function simulates the controller refreshing an instance and getting
    /// the new state (stats/counters) between two polls.
    async fn set_observation(
        instance: &Arc<Instance>,
        thread_count: u32,
        per_thread_util: f64,
        read_io_count: u64,
    ) {
        let mut status = instance.status.write().await;
        status.thread_count = thread_count;
        status.per_thread_util = per_thread_util;
        status.perf.as_mut().unwrap().read_io_count = read_io_count;
    }

    /// Store the SCSI generation on `instance`. Other perf fields stay as they
    /// are, including the completed-read count written by [`set_observation`].
    async fn set_io_generation(instance: &Arc<Instance>, io_generation: u64) {
        let mut status = instance.status.write().await;
        status.perf.as_mut().unwrap().io_generation = Some(io_generation);
    }

    /// Establish a baseline window of `baseline_iops` ops/sec ending at `t1`.
    async fn seed_baseline_rate(
        engine: &ThresholdEngine,
        instance: &Arc<Instance>,
        thread_count: u32,
        baseline_iops: u64,
        t0: Instant,
        t1: Instant,
    ) {
        engine.on_instance_added(instance).await;
        // Park util exactly at the up threshold so neither up nor down fires.
        let steady_util = engine.cfg.scale_up_threshold;
        set_observation(instance, thread_count, steady_util, 0).await;
        assert_eq!(
            engine.evaluate(instance, &context_at(t0)).await,
            ScaleAction::None
        );
        set_observation(instance, thread_count, steady_util, baseline_iops).await;
        assert_eq!(
            engine.evaluate(instance, &context_at(t1)).await,
            ScaleAction::None
        );
    }

    /// Helper function that simulates the engine evaluating an Instance over
    /// two ticks. The starting read I/O count is `start_read_io_count` and
    /// one second later the second sample is `end_read_io_count`.
    /// Per-thread utilisation is [`ThresholdEngine::holding_util`] for
    /// `thread_count`, so the engine holds.
    ///
    /// Returns that second instant.
    async fn seed_io_window(
        engine: &ThresholdEngine,
        instance: &Arc<Instance>,
        thread_count: u32,
        start_read_io_count: u64,
        end_read_io_count: u64,
        t0: Instant,
    ) -> Instant {
        // add the instance to the engine
        engine.on_instance_added(instance).await;

        let steady_util = engine.holding_util(thread_count);
        // The first total is only a start. One second later the engine
        // subtracts it from the second total and remembers that completed-read
        // rate.
        set_observation(instance, thread_count, steady_util, start_read_io_count).await;
        assert_eq!(
            engine.evaluate(instance, &context_at(t0)).await,
            ScaleAction::None
        );
        let t1 = t0 + Duration::from_secs(1);
        set_observation(instance, thread_count, steady_util, end_read_io_count).await;
        assert_eq!(
            engine.evaluate(instance, &context_at(t1)).await,
            ScaleAction::None
        );
        t1
    }

    /// A VM's decision inputs, copied out of the engine so a test can assert
    /// them after the engine lock is released.
    struct IoDecisionState {
        /// Remembered completed-I/O rate, in operations per second, for the
        /// open baseline window. Zero until that window has two samples.
        baseline_iops: u64,

        /// Cumulative completed-I/O count at the start of the baseline window.
        /// `None` when that window is absent, including while a scale-up hold
        /// has cleared it.
        window_start_count: Option<u64>,

        /// Scale-ups reverted by validation since the last kept scale-up or
        /// applied scale-down.
        failed_ups: u32,

        /// Scale-downs reverted by validation since the last kept scale-down
        /// or applied scale-up.
        failed_downs: u32,

        /// Consecutive polls on which the pool is larger than the scale-down
        /// target.
        low_util_polls: u32,

        /// Whether scale-up is held after a reverted scale-up, through the
        /// settle period and the following baseline measurement.
        holding_scale_up: bool,

        /// Whether a scale action is still waiting for its performance check.
        validating: bool,

        /// Polls left in the post-revert hold. `None` when scale-up is not
        /// held.
        hold_polls_remaining: Option<u32>,

        /// Completed-I/O count where the current recovery measurement opened.
        /// `None` during grace, or when scale-up is not held.
        recovery_window_start: Option<u64>,
    }

    /// Extract `id`'s decision inputs out of `engine`.
    async fn io_decision_state(engine: &ThresholdEngine, id: &str) -> IoDecisionState {
        let state = engine.state.lock().await;
        let instance_state = state.get(id).expect("instance has engine state");
        IoDecisionState {
            baseline_iops: instance_state.current_baseline_iops,
            window_start_count: instance_state
                .baseline_window_start
                .map(|sample| sample.io_count),
            failed_ups: instance_state.consecutive_failed_ups,
            failed_downs: instance_state.consecutive_failed_downs,
            low_util_polls: instance_state.low_util_polls,
            holding_scale_up: instance_state.post_revert_up_hold.is_some(),
            validating: instance_state.pending_validation.is_some(),
            hold_polls_remaining: match instance_state.post_revert_up_hold {
                Some(PostRevertUpHold::Grace { polls_remaining })
                | Some(PostRevertUpHold::Recovery {
                    polls_remaining, ..
                }) => Some(polls_remaining),
                None => None,
            },
            recovery_window_start: match instance_state.post_revert_up_hold {
                Some(PostRevertUpHold::Recovery { window_start, .. }) => {
                    Some(window_start.io_count)
                }
                _ => None,
            },
        }
    }

    /// Creates an engine suitable for the counter-reset tests.
    ///
    /// `sustain_polls` is how many quiet polls a scale-down needs. The tests
    /// need 2, so one idle poll is not enough, and a reverted scale-down would
    /// raise that to 4.
    /// `validation_polls` is the wait before an IOPS check. Zero judges on the
    /// next poll, where the scale-down test drops the count. Two leaves the
    /// scale-up test's drop inside the wait.
    /// The scale-up threshold is 80% and both IOPS checks are 5%, so a busy
    /// pool can scale and a collapsed rate can revert. A reverted scale-up
    /// waits one poll, then measures a new baseline for two.
    fn counter_reset_engine(sustain_polls: u64, validation_polls: u64) -> ThresholdEngine {
        new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_down_revert_drop: 0.05,
            scale_validation_delay_secs: polls(validation_polls),
            scale_down_sustain_secs: polls(sustain_polls),
            post_revert_up_grace_secs: polls(1),
            post_revert_up_recovery_secs: polls(2),
            ..Default::default()
        })
    }

    /// Test that performance-revert log line includes VM id and the
    /// reverted action.
    #[test]
    fn performance_revert_log_contains_decision_inputs() {
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || BufferWriter(Arc::clone(&writer_output)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        log_performance_revert("vm-1", "up", 6, 5, 155_000, 122_000, 162_750.0);

        let rendered = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(rendered.contains("performance validation failed; reverting previous scale"));
        assert!(rendered.contains("vm=vm-1"));
        assert!(rendered.contains("reverted_action=up"));
        assert!(rendered.contains("baseline_iops=155000"));
        assert!(rendered.contains("observed_iops=122000"));
        assert!(rendered.contains("required_iops=162750"));
        assert!(rendered.contains("thr=6->5"));
    }

    #[fixture]
    fn engine() -> ThresholdEngine {
        new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_validation_delay_secs: 0,
            ..Default::default()
        })
    }

    /// Test that an IOPS-rate drop after scale-up triggers revert.
    #[rstest]
    #[tokio::test]
    async fn scale_up_revert_fires_on_iops_rate_drop(
        engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 5, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(6),
                    prev_thread_count: 5,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        // Validation window: only 50k ops over 1s → 50k IOPS (< 105k required).
        set_observation(&instance, 6, 0.6, 150_000).await;

        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::Revert(5)
        );
    }

    /// Test that flat post-scale IOPS/rate during validation triggers
    /// revert.
    #[rstest]
    #[tokio::test]
    async fn scale_up_flat_rate_reverts(
        engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 3, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(4),
                    prev_thread_count: 3,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        // +1% ops over the validation second → still below 5% gain.
        set_observation(&instance, 4, 0.6, 101_000).await;

        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::Revert(3)
        );
    }

    /// Test that a sufficient post-scale IOPS-rate gain keeps the scale-up.
    #[rstest]
    #[tokio::test]
    async fn scale_up_rate_gain_keeps_scale(
        engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 3, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(4),
                    prev_thread_count: 3,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        // +10% ops/sec during validation → above 5% min gain.
        set_observation(&instance, 4, 0.6, 210_000).await;

        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::None
        );
    }

    /// Test that a failed scale-up enters grace then recovery: scale-up is
    /// blocked while a settled baseline is measured, then the next up uses
    /// that recovery-window IOPS (not a depressed post-revert blip).
    #[rstest]
    #[tokio::test]
    async fn test_failed_scale_up_grace_then_recovery_baseline(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_validation_delay_secs: 0,
            post_revert_up_grace_secs: polls(1),
            post_revert_up_recovery_secs: polls(2),
            ..Default::default()
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 3, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(4),
                    prev_thread_count: 3,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        set_observation(&instance, 4, 0.95, 101_000).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::Revert(3)
        );

        // Grace: util blip / depressed IOPS must not produce a scale-up.
        set_observation(&instance, 3, 0.4, 150_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_validate + Duration::from_secs(1)))
                .await,
            ScaleAction::None
        );

        // Recovery tick 1: enter recovery window (anchor), still blocked.
        set_observation(&instance, 3, 0.95, 150_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_validate + Duration::from_secs(2)))
                .await,
            ScaleAction::None
        );

        // Recovery tick 2: measure ~100k IOPS over 1s, still blocked.
        set_observation(&instance, 3, 0.95, 250_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_validate + Duration::from_secs(3)))
                .await,
            ScaleAction::None
        );

        // Hold complete: scale-up allowed; baseline is the recovery-window rate
        // (~100k), so min_target reflects that — not the grace-period blip.
        set_observation(&instance, 3, 0.95, 350_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_validate + Duration::from_secs(4)))
                .await,
            ScaleAction::Up(4)
        );
        {
            let state = engine.state.lock().await;
            let instance_state = state.get(&instance.id).unwrap();
            // Recovery anchored at 150k @ +2s through 350k @ +4s → 100k IOPS.
            assert_eq!(instance_state.current_baseline_iops, 100_000);
            assert!(instance_state.post_revert_up_hold.is_none());
        }
    }

    /// Test that scale-down remains allowed during the post-revert up hold.
    #[rstest]
    #[tokio::test]
    async fn test_scale_down_allowed_during_post_revert_up_hold(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_validation_delay_secs: 0,
            scale_down_sustain_secs: polls(1),
            post_revert_up_grace_secs: polls(2),
            post_revert_up_recovery_secs: polls(2),
            ..Default::default()
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 3, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(4),
                    prev_thread_count: 3,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        set_observation(&instance, 4, 0.95, 101_000).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::Revert(3)
        );

        // During grace, low util can still scale down.
        set_observation(&instance, 3, 0.0, 101_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_validate + Duration::from_secs(1)))
                .await,
            ScaleAction::Down(2)
        );
    }
    /// Test that scale-down validation does not revert when util stays low
    /// (demand left; IOPS collapse is expected).
    #[rstest]
    #[tokio::test]
    async fn scale_down_keeps_shrink_when_util_stays_low(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_down_revert_drop: 0.05,
            scale_validation_delay_secs: 0,
            scale_down_sustain_secs: polls(1),
            ..Default::default()
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 4, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Down(1),
                    prev_thread_count: 4,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        // IOPS collapsed, but util remains below the up threshold.
        set_observation(&instance, 1, 0.0, 100_001).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::None
        );
    }

    /// Test that scale-down validation reverts when util is still high (demand
    /// remains) but IOPS fell beyond the tolerated drop.
    #[rstest]
    #[tokio::test]
    async fn scale_down_reverts_when_util_stays_high_and_iops_drop(
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_down_revert_drop: 0.05,
            scale_validation_delay_secs: 0,
            ..Default::default()
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;
        let t_validate = t1 + Duration::from_secs(1);

        seed_baseline_rate(&engine, &instance, 4, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Down(2),
                    prev_thread_count: 4,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        // Demand still present (util above up threshold) but IOPS collapsed.
        set_observation(&instance, 2, 0.95, 110_000).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_validate)).await,
            ScaleAction::Revert(4)
        );
    }

    /// Tests that a generation change drops the remembered rate and doesn't
    /// make a scale decision on that poll. The next poll measures only I/O
    /// completed after the change.
    #[rstest]
    #[tokio::test]
    async fn test_io_counter_reset_while_watching_does_not_scale(
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        // Arrange: a remembered rate, with utilisation high enough to scale up.
        let engine = counter_reset_engine(2, 0);
        let t0 = Instant::now();
        let t1 = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        let t_drop = t1 + Duration::from_secs(1);

        // Act: the generation changes and the completed-read count goes
        // backwards.
        set_observation(&instance, 4, 0.9, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: no scale, and the window restarts at the new total.
        let state = io_decision_state(&engine, &instance.id).await;
        assert_eq!(state.window_start_count, Some(IO_AFTER_DETACH));
        assert_eq!(state.baseline_iops, 0);
        assert!(!state.holding_scale_up);
        assert_eq!(state.failed_ups, 0);
        assert_eq!(state.failed_downs, 0);

        // Act: one second of reads after the drop, still busy.
        let t_next = t_drop + Duration::from_secs(1);
        set_observation(&instance, 4, 0.9, IO_AFTER_DETACH + 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_next)).await,
            ScaleAction::Up(5)
        );
        // Assert: the scale-up uses the rate since the drop.
        assert_eq!(
            io_decision_state(&engine, &instance.id).await.baseline_iops,
            1
        );
    }

    /// Tests that a generation change during scale validation ends that
    /// validation without a revert or a failure. The pool stays at the size
    /// already applied.
    ///
    /// The scale-up cases wait two polls, so the drop lands while the check is
    /// still counting. The scale-down case is judged on the drop itself, while
    /// the threads are still busy, and the quiet-poll requirement stays at 2.
    ///
    /// The unverified scale is kept, but the next poll still scales from CPU
    /// using the post-reset rate: further up when the pool stays busy, back
    /// down when the extra thread only spreads the same load (0.56 on 5
    /// threads is the 4-thread holding load), and back up when the smaller
    /// pool is overloaded.
    #[rstest]
    #[case::scale_up(2, ScaleAction::Up(5), 0.9, ScaleAction::Up(6))]
    #[case::scale_up_undone(2, ScaleAction::Up(5), 0.56, ScaleAction::Down(4))]
    #[case::scale_down_undone(0, ScaleAction::Down(2), 0.95, ScaleAction::Up(3))]
    #[tokio::test]
    async fn test_io_counter_reset_during_validation_does_not_revert(
        #[case] validation_polls: u64,
        #[case] applied: ScaleAction,
        #[case] per_thread_util: f64,
        #[case] next_action: ScaleAction,
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        let thread_count = applied.target().unwrap();
        // Arrange: a scale action waiting for its IOPS check.
        let engine = counter_reset_engine(2, validation_polls);
        let t0 = Instant::now();
        let t_apply = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: applied,
                    prev_thread_count: 4,
                    prev_io_count_total: IO_BEFORE_DETACH,
                    applied_at: t_apply,
                },
            )
            .await;

        // Act: the generation changes and the completed-read count goes
        // backwards.
        let t_drop = t_apply + Duration::from_secs(1);
        set_observation(&instance, thread_count, per_thread_util, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: validation ends with no revert and no failure.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(!state.validating);
        assert!(!state.holding_scale_up);
        assert_eq!(state.failed_ups, 0);
        assert_eq!(state.failed_downs, 0);
        assert_eq!(engine.scale_down_sustain_polls(state.failed_downs), 2);
        assert_eq!(state.window_start_count, Some(IO_AFTER_DETACH));

        // Act: one second of reads at the applied pool size.
        let t_next = t_drop + Duration::from_secs(1);
        set_observation(
            &instance,
            thread_count,
            per_thread_util,
            IO_AFTER_DETACH + 1,
        )
        .await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_next)).await,
            next_action
        );
        // Assert: the scale uses the rate since the drop.
        assert_eq!(
            io_decision_state(&engine, &instance.id).await.baseline_iops,
            1
        );
    }

    /// Tests that a generation change during the post-revert baseline
    /// measurement keeps scale-up blocked and starts that measurement over
    /// from the new total. The hold and its failure streak stay.
    #[rstest]
    #[tokio::test]
    async fn test_io_counter_reset_restarts_hold_baseline_measurement(
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        // Arrange: a reverted scale-up whose baseline measurement is underway.
        let engine = counter_reset_engine(2, 0);
        let t0 = Instant::now();
        let t_apply = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(5),
                    prev_thread_count: 4,
                    prev_io_count_total: IO_BEFORE_DETACH,
                    applied_at: t_apply,
                },
            )
            .await;
        set_observation(&instance, 5, 0.95, IO_BEFORE_DETACH + 1).await;
        let t_revert = t_apply + Duration::from_secs(1);
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_revert)).await,
            ScaleAction::Revert(4)
        );
        set_observation(&instance, 4, 0.95, IO_BEFORE_DETACH + 1).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_revert + Duration::from_secs(1)))
                .await,
            ScaleAction::None
        );
        let t_anchor = t_revert + Duration::from_secs(2);
        set_observation(&instance, 4, 0.95, IO_BEFORE_DETACH + 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_anchor)).await,
            ScaleAction::None
        );
        assert!(
            io_decision_state(&engine, &instance.id)
                .await
                .holding_scale_up
        );

        // Act: the generation changes during that measurement.
        let t_drop = t_anchor + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: scale-up stays held, and the measurement restarts at the new
        // total.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(state.holding_scale_up);
        assert_eq!(state.hold_polls_remaining, Some(2));
        assert_eq!(state.recovery_window_start, Some(IO_AFTER_DETACH));
        assert_eq!(state.failed_ups, 1);
        assert_eq!(state.window_start_count, Some(IO_AFTER_DETACH));

        // Act: the restarted measurement runs for its two polls.
        let t_mid = t_drop + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH + 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_mid)).await,
            ScaleAction::None
        );
        let t_done = t_mid + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH + 2).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_done)).await,
            ScaleAction::Up(5)
        );
        // Assert: the hold ends and the scale-up uses the rate since the drop.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(!state.holding_scale_up);
        assert_eq!(state.baseline_iops, 1);
        assert_eq!(state.window_start_count, Some(IO_AFTER_DETACH));
    }

    /// Tests that a generation change does not scale down on that poll and
    /// does not clear the quiet-poll count already accumulated.
    #[rstest]
    #[tokio::test]
    async fn test_io_counter_reset_preserves_quiet_polls_and_does_not_scale_down(
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        // Arrange: one quiet poll toward a scale-down.
        let engine = counter_reset_engine(2, 0);
        engine.on_instance_added(&instance).await;
        let t0 = Instant::now();

        set_observation(&instance, 4, 0.0, IO_BEFORE_DETACH).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t0)).await,
            ScaleAction::None
        );
        assert_eq!(
            io_decision_state(&engine, &instance.id)
                .await
                .low_util_polls,
            1
        );

        // Act: the generation changes while the threads stay idle.
        let t_drop = t0 + Duration::from_secs(1);
        set_observation(&instance, 4, 0.0, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: no scale-down, and the quiet-poll count is still there.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(state.low_util_polls >= 1);
        assert_eq!(state.failed_downs, 0);

        // Act: another idle poll after the drop.
        let t_next = t_drop + Duration::from_secs(1);
        set_observation(&instance, 4, 0.0, IO_AFTER_DETACH).await;
        // Assert: the quiet polls earn the scale-down.
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_next)).await,
            ScaleAction::Down(2)
        );
    }

    /// Tests that a generation change restarts the I/O window when the
    /// completed-I/O count does not fall. That poll does not scale.
    #[rstest]
    #[tokio::test]
    async fn test_io_counter_reset_when_count_does_not_fall_does_not_scale(
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a same-slot swap. The swap's new I/O
        /// covers the removed lifetime, so this total does not fall.
        const IO_BEFORE_DETACH: u64 = 5;

        let instance = instance.await;
        // Arrange: a remembered rate, with utilisation high enough to scale up.
        let engine = counter_reset_engine(2, 0);
        let t0 = Instant::now();
        let t1 = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        let t_swap = t1 + Duration::from_secs(1);

        // Act: only the generation changes.
        set_observation(&instance, 4, 0.9, IO_BEFORE_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_swap)).await,
            ScaleAction::None
        );
        // Assert: no scale, and the window restarts at this poll's total.
        let state = io_decision_state(&engine, &instance.id).await;
        assert_eq!(state.window_start_count, Some(IO_BEFORE_DETACH));
        assert_eq!(state.baseline_iops, 0);
        assert!(!state.holding_scale_up);

        // Act: one second of reads after the swap, still busy.
        let t_next = t_swap + Duration::from_secs(1);
        set_observation(&instance, 4, 0.9, IO_BEFORE_DETACH + 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_next)).await,
            ScaleAction::Up(5)
        );
        // Assert: the scale-up uses the rate since the swap.
        assert_eq!(
            io_decision_state(&engine, &instance.id).await.baseline_iops,
            1
        );
    }

    /// Tests that abandoning validation on a generation change leaves both
    /// failure streaks unchanged.
    #[rstest]
    #[case::scale_up(2, ScaleAction::Up(5), 0.9, 2, 3)]
    #[case::scale_down(0, ScaleAction::Down(2), 0.95, 2, 3)]
    #[tokio::test]
    async fn test_io_counter_reset_during_validation_keeps_failure_streak(
        #[case] validation_polls: u64,
        #[case] applied: ScaleAction,
        #[case] per_thread_util: f64,
        #[case] failed_ups: u32,
        #[case] failed_downs: u32,
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        let thread_count = applied.target().unwrap();
        // Arrange: a scale action waiting for its IOPS check, with failures
        // already counted.
        let engine = counter_reset_engine(2, validation_polls);
        let t0 = Instant::now();
        let t_apply = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: applied,
                    prev_thread_count: 4,
                    prev_io_count_total: IO_BEFORE_DETACH,
                    applied_at: t_apply,
                },
            )
            .await;
        {
            let mut state = engine.state.lock().await;
            let instance_state = state.get_mut(&instance.id).unwrap();
            instance_state.consecutive_failed_ups = failed_ups;
            instance_state.consecutive_failed_downs = failed_downs;
        }

        // Act: the generation changes during that check.
        let t_drop = t_apply + Duration::from_secs(1);
        set_observation(&instance, thread_count, per_thread_util, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: the streaks are neither cleared nor incremented.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(!state.validating);
        assert!(!state.holding_scale_up);
        assert_eq!(state.failed_ups, failed_ups);
        assert_eq!(state.failed_downs, failed_downs);
    }

    /// Tests that a generation change during post-revert grace leaves the hold
    /// and its remaining polls in place. Later polls of the same generation
    /// continue that hold instead of resetting again, and scale-up resumes
    /// only after the full grace and recovery.
    #[rstest]
    #[tokio::test]
    async fn test_io_counter_reset_during_grace_keeps_the_hold(#[future] instance: Arc<Instance>) {
        /// Completed-I/O count before a LUN detach removes part of the lifetime
        /// total.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count once that LUN's lifetime has left the sum.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        // Arrange: a reverted scale-up whose grace poll has not run yet.
        let engine = counter_reset_engine(2, 0);
        let t0 = Instant::now();
        let t_apply = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(5),
                    prev_thread_count: 4,
                    prev_io_count_total: IO_BEFORE_DETACH,
                    applied_at: t_apply,
                },
            )
            .await;
        set_observation(&instance, 5, 0.95, IO_BEFORE_DETACH + 1).await;
        let t_revert = t_apply + Duration::from_secs(1);
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_revert)).await,
            ScaleAction::Revert(4)
        );
        let state = io_decision_state(&engine, &instance.id).await;
        assert_eq!(state.hold_polls_remaining, Some(1));
        assert_eq!(state.failed_ups, 1);

        // Act: the generation changes during grace.
        let t_drop = t_revert + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH).await;
        set_io_generation(&instance, 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::None
        );
        // Assert: grace is still the hold, with the same poll remaining.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(state.holding_scale_up);
        assert_eq!(state.hold_polls_remaining, Some(1));
        assert_eq!(state.recovery_window_start, None);
        assert_eq!(state.window_start_count, None);
        assert_eq!(state.failed_ups, 1);

        // Act: the next poll is the same generation, so grace advances.
        let t_grace = t_drop + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_grace)).await,
            ScaleAction::None
        );
        // Assert: this poll spent the remaining grace poll and did not reset.
        let state = io_decision_state(&engine, &instance.id).await;
        assert_eq!(state.hold_polls_remaining, Some(0));
        assert_eq!(state.recovery_window_start, None);
        assert_eq!(state.failed_ups, 1);

        // Act: grace is finished, so recovery anchors on this poll.
        let t_recovery = t_grace + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH + 1).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_recovery)).await,
            ScaleAction::None
        );
        // Assert: recovery starts at this poll, not at the generation change.
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(state.holding_scale_up);
        assert_eq!(state.hold_polls_remaining, Some(2));
        assert_eq!(state.recovery_window_start, Some(IO_AFTER_DETACH + 1));

        // Act: the first recovery poll, still busy.
        let t_mid = t_recovery + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH + 2).await;
        // Assert: scale-up is still held.
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_mid)).await,
            ScaleAction::None
        );

        // Act: the last recovery poll.
        let t_done = t_mid + Duration::from_secs(1);
        set_observation(&instance, 4, 0.95, IO_AFTER_DETACH + 3).await;
        // Assert: the hold ends only now and scales up from the recovery rate.
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_done)).await,
            ScaleAction::Up(5)
        );
        let state = io_decision_state(&engine, &instance.id).await;
        assert!(!state.holding_scale_up);
        assert_eq!(state.baseline_iops, 1);
    }

    /// Tests that a completed-I/O count that falls without a generation change
    /// still scales from CPU, and the window stays where it was.
    #[rstest]
    #[tokio::test]
    async fn test_io_count_drop_with_same_generation_still_scales(
        #[future] instance: Arc<Instance>,
    ) {
        /// Completed-I/O count before the total falls.
        const IO_BEFORE_DETACH: u64 = 5;
        /// Completed-I/O count after the total falls.
        const IO_AFTER_DETACH: u64 = 1;

        let instance = instance.await;
        // Arrange: a remembered rate, with utilisation high enough to scale up.
        let engine = counter_reset_engine(2, 0);
        let t0 = Instant::now();
        let t1 = seed_io_window(
            &engine,
            &instance,
            4,
            IO_BEFORE_DETACH - 1,
            IO_BEFORE_DETACH,
            t0,
        )
        .await;

        // Act: the count falls and the generation stays 0.
        let t_drop = t1 + Duration::from_secs(1);
        set_observation(&instance, 4, 0.9, IO_AFTER_DETACH).await;
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_drop)).await,
            ScaleAction::Up(5)
        );
        // Assert: the window is still the one seeded before the drop.
        let state = io_decision_state(&engine, &instance.id).await;
        assert_eq!(state.window_start_count, Some(IO_BEFORE_DETACH - 1));
        assert!(!state.holding_scale_up);
    }

    /// Test that backoff doubles from the base, caps at the maximum, never
    /// drops below the base, and is disabled by a zero maximum.
    #[test]
    fn test_backoff_polls_doubles_and_caps() {
        let got: Vec<u32> = (0..6).map(|n| backoff_polls(3, n, 30)).collect();
        assert_eq!(got, vec![3, 6, 12, 24, 30, 30]);
        assert_eq!(backoff_polls(3, 100, 30), 30);
        assert_eq!(backoff_polls(3, 4, 0), 3);
        assert_eq!(backoff_polls(12, 2, 5), 12);
    }

    /// Apply a scale action at `at` against a 100k IOPS baseline and validate
    /// it one second later with `io_delta` completed operations.
    async fn apply_and_validate(
        engine: &ThresholdEngine,
        instance: &Arc<Instance>,
        action: ScaleAction,
        prev_thread_count: u32,
        io_delta: u64,
        at: Instant,
    ) -> ScaleAction {
        engine
            .state
            .lock()
            .await
            .get_mut(&instance.id)
            .unwrap()
            .current_baseline_iops = 100_000;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action,
                    prev_thread_count,
                    prev_io_count_total: 0,
                    applied_at: at,
                },
            )
            .await;
        let target = action.target().unwrap();
        set_observation(instance, target, 0.95, io_delta).await;
        engine
            .evaluate(instance, &context_at(at + Duration::from_secs(1)))
            .await
    }

    /// Test that each consecutive failed scale-up doubles the post-revert
    /// hold up to the cap, extending grace while recovery stays fixed, and
    /// that a kept scale-up resets the backoff.
    #[rstest]
    #[tokio::test]
    async fn test_failed_scale_ups_back_off_until_kept(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_validation_delay_secs: 0,
            post_revert_up_grace_secs: polls(1),
            post_revert_up_recovery_secs: polls(2),
            post_revert_up_backoff_max_secs: polls(12),
            ..Default::default()
        });
        engine.on_instance_added(&instance).await;
        let start = Instant::now();

        // Holds of 3, 6, 12, 12 polls minus the 2 recovery polls.
        for (i, expected_grace) in [1, 4, 10, 10].into_iter().enumerate() {
            let at = start + Duration::from_secs(10 * i as u64);
            assert_eq!(
                apply_and_validate(&engine, &instance, ScaleAction::Up(4), 3, 1_000, at).await,
                ScaleAction::Revert(3)
            );
            let state = engine.state.lock().await;
            let instance_state = state.get(&instance.id).unwrap();
            assert_eq!(instance_state.consecutive_failed_ups, i as u32 + 1);
            assert!(matches!(
                instance_state.post_revert_up_hold,
                Some(PostRevertUpHold::Grace { polls_remaining }) if polls_remaining == expected_grace
            ));
        }

        let at = start + Duration::from_secs(100);
        assert_eq!(
            apply_and_validate(&engine, &instance, ScaleAction::Up(4), 3, 200_000, at).await,
            ScaleAction::None
        );
        let state = engine.state.lock().await;
        assert_eq!(state.get(&instance.id).unwrap().consecutive_failed_ups, 0);
        drop(state);
        assert_eq!(engine.post_revert_up_grace_polls(1), 1);
    }

    /// Test that each consecutive failed scale-down doubles the sustain
    /// requirement up to the cap, and that an applied scale-up resets it.
    #[rstest]
    #[tokio::test]
    async fn test_failed_scale_downs_back_off_until_scale_up(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_down_revert_drop: 0.05,
            scale_validation_delay_secs: 0,
            scale_down_sustain_secs: polls(3),
            scale_down_backoff_max_secs: polls(20),
            ..Default::default()
        });
        engine.on_instance_added(&instance).await;
        let start = Instant::now();

        for (i, expected_sustain) in [6, 12, 20].into_iter().enumerate() {
            let at = start + Duration::from_secs(10 * i as u64);
            assert_eq!(
                apply_and_validate(&engine, &instance, ScaleAction::Down(2), 4, 1_000, at).await,
                ScaleAction::Revert(4)
            );
            let failures = engine
                .state
                .lock()
                .await
                .get(&instance.id)
                .unwrap()
                .consecutive_failed_downs;
            assert_eq!(failures, i as u32 + 1);
            assert_eq!(engine.scale_down_sustain_polls(failures), expected_sustain);
        }

        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(5),
                    prev_thread_count: 4,
                    prev_io_count_total: 0,
                    applied_at: start + Duration::from_secs(100),
                },
            )
            .await;
        let state = engine.state.lock().await;
        assert_eq!(state.get(&instance.id).unwrap().consecutive_failed_downs, 0);
    }

    /// Test that an applied action resets only the evidence for its own
    /// direction, and that non-scaling actions reset nothing.
    #[rstest]
    #[case::up(ScaleAction::Up(4), 0, 2, 0, true)]
    #[case::down(ScaleAction::Down(2), 0, 0, 3, false)]
    #[case::none(ScaleAction::None, 5, 2, 3, true)]
    #[case::revert(ScaleAction::Revert(3), 5, 2, 3, true)]
    #[tokio::test]
    async fn test_reset_after_applied(
        #[future] instance: Arc<Instance>,
        #[case] action: ScaleAction,
        #[case] low_util_polls: u32,
        #[case] consecutive_failed_ups: u32,
        #[case] consecutive_failed_downs: u32,
        #[case] post_revert_up_hold: bool,
    ) {
        let mut instance_state = InstanceState::new(instance.await);
        instance_state.low_util_polls = 5;
        instance_state.consecutive_failed_ups = 2;
        instance_state.consecutive_failed_downs = 3;
        instance_state.begin_post_revert_up_hold(1);

        instance_state.reset_after_applied(action);

        assert_eq!(instance_state.low_util_polls, low_util_polls);
        assert_eq!(
            instance_state.consecutive_failed_ups,
            consecutive_failed_ups
        );
        assert_eq!(
            instance_state.consecutive_failed_downs,
            consecutive_failed_downs
        );
        assert_eq!(
            instance_state.post_revert_up_hold.is_some(),
            post_revert_up_hold
        );
    }

    /// Test that percent fields serde as human percents on the wire and
    /// fractions in memory.
    #[test]
    fn percent_wire_format_round_trips() {
        let config: ThresholdConfig =
            serde_json::from_str(r#"{"scale_up_min_gain_percent":10}"#).unwrap();
        assert!((config.scale_up_min_gain - 0.10).abs() < f64::EPSILON);

        let serialized = serde_json::to_string(&config).unwrap();
        assert!(serialized.contains(r#""scale_up_min_gain_percent":10.0"#));
        assert!(
            serde_json::from_str::<ThresholdConfig>(r#"{"scale_up_revert_drop_percent":10}"#)
                .is_err()
        );
    }

    #[test]
    fn test_validation_polls_increase_with_target_thread_count() {
        let engine = new_engine(ThresholdConfig {
            scale_validation_delay_secs: polls(2),
            scale_validation_delay_per_thread_secs: polls(3),
            ..Default::default()
        });

        assert_eq!(engine.validation_sample_polls(1), 5);
        assert_eq!(engine.validation_sample_polls(4), 14);
    }

    /// Test that while a prior scale-up is pending validation, further
    /// scale-ups are suppressed.
    #[rstest]
    #[test(tokio::test)]
    async fn no_scale_up_during_pending_validation(
        engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;

        seed_baseline_rate(&engine, &instance, 4, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(5),
                    prev_thread_count: 4,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;

        set_observation(&instance, 5, 0.88, 220_000).await;

        for i in 0..engine.polls.scale_validation_delay {
            assert_eq!(
                engine
                    .evaluate(
                        &instance,
                        &context_at(t_apply + Duration::from_secs(u64::from(i) + 1))
                    )
                    .await,
                ScaleAction::None
            );
        }

        // Validation tick settles the scale-up without proposing another
        // action.
        let t_settle = t_apply + Duration::from_secs(1);
        assert_eq!(
            engine.evaluate(&instance, &context_at(t_settle)).await,
            ScaleAction::None
        );

        // Next tick with sustained high util may scale again.
        set_observation(&instance, 5, 0.88, 330_000).await;
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_settle + Duration::from_secs(1)))
                .await,
            ScaleAction::Up(6)
        );
    }

    /// Test that a scale up is revert after the validation period if
    /// performance doesn't increase much.
    #[rstest]
    #[test(tokio::test)]
    async fn pending_validation_reverts_regressive_scale(
        _engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig {
            scale_up_threshold: 0.8,
            scale_up_min_gain: 0.05,
            scale_validation_delay_secs: polls(2),
            ..Default::default()
        });
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        let t_apply = t1;

        seed_baseline_rate(&engine, &instance, 4, 100_000, t0, t1).await;
        engine
            .on_applied(
                &instance.id,
                AppliedOutcome::Success {
                    action: ScaleAction::Up(5),
                    prev_thread_count: 4,
                    prev_io_count_total: 100_000,
                    applied_at: t_apply,
                },
            )
            .await;
        set_observation(&instance, 5, 0.88, 140_000).await;

        for i in 0..engine.polls.scale_validation_delay {
            assert_eq!(
                engine
                    .evaluate(
                        &instance,
                        &context_at(t_apply + Duration::from_secs(u64::from(i) + 1))
                    )
                    .await,
                ScaleAction::None
            );
        }
        // 40k ops over ~3s ≈ 13k IOPS ≪ 105k required.
        assert_eq!(
            engine
                .evaluate(&instance, &context_at(t_apply + Duration::from_secs(3)))
                .await,
            ScaleAction::Revert(4)
        );
    }

    /// Test that scale-up decision logs current/min IOPS and validation delay.
    #[rstest]
    #[tokio::test]
    async fn scale_up_log_includes_iops_targets(
        engine: ThresholdEngine,
        #[future] instance: Arc<Instance>,
    ) {
        let instance = instance.await;
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || BufferWriter(Arc::clone(&writer_output)))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(1);
        seed_baseline_rate(&engine, &instance, 2, 100_000, t0, t1).await;
        set_observation(&instance, 2, 0.9, 100_000).await;

        assert_eq!(
            engine.evaluate(&instance, &context_at(t1)).await,
            ScaleAction::Up(3)
        );

        let rendered = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(rendered.contains("event=\"scale_up\"") || rendered.contains("event=scale_up"));
        assert!(rendered.contains("current_iops=100000"));
        assert!(rendered.contains("min_target_iops=105000"));
        assert!(rendered.contains("validation_after_secs=10"));
    }

    /// Test that a missing `threshold.json` still builds an engine with
    /// defaults.
    #[test]
    fn missing_config_file_uses_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let mut durations = PollPeriod::new(POLL_SECS, false).converter();
        let engine = ThresholdEngine::from_config_dir(
            &Path::new(dir.path().to_str().unwrap()),
            &mut durations,
        )
        .unwrap();
        durations.finish().unwrap();
        assert_eq!(engine.name(), super::ENGINE_NAME);
        let _ = engine.config();
    }

    /// Tests that the default durations are multiples of the default
    /// controller poll period.
    #[test]
    fn test_defaults_are_multiples_of_default_poll_period() {
        let mut durations = crate::config::Config::default().poll_period().converter();
        ThresholdEngine::new(ThresholdConfig::default(), &mut durations).unwrap();
        durations.finish().unwrap();
    }

    /// Tests that every duration that is not a multiple of the poll period is
    /// reported in a single error.
    #[test]
    fn test_durations_not_poll_multiples_are_all_rejected() {
        let cfg = ThresholdConfig {
            scale_down_sustain_secs: 25,
            post_revert_up_grace_secs: 5,
            ..Default::default()
        };
        let err = try_new_engine(cfg, false).err().unwrap();
        assert!(err.contains("scale_down_sustain_secs (25)"), "{err}");
        assert!(err.contains("post_revert_up_grace_secs (5)"), "{err}");
    }

    /// Tests that rounding converts durations to the next whole poll and
    /// that the effective configuration shows the rounded values.
    #[test]
    fn test_rounded_durations_are_used_and_dumped() {
        let cfg = ThresholdConfig {
            scale_down_sustain_secs: 25,
            scale_validation_delay_secs: 1,
            ..Default::default()
        };
        let engine = try_new_engine(cfg, true).unwrap();
        assert_eq!(engine.polls.scale_down_sustain, 3);
        assert_eq!(engine.polls.scale_validation_delay, 1);
        let dumped = engine.dump_config();
        assert_eq!(dumped["scale_down_sustain_secs"], 30);
        assert_eq!(dumped["scale_validation_delay_secs"], 10);
    }

    /// Test that CPU utilisation below scale-up/down thresholds yields
    /// Hold/`None`.
    #[rstest]
    #[tokio::test]
    async fn evaluate_holds_when_util_below_thresholds(#[future] instance: Arc<Instance>) {
        let instance = instance.await;
        let engine = new_engine(ThresholdConfig::default());
        let action = engine
            .evaluate(&instance, &context_at(Instant::now()))
            .await;
        assert_eq!(action, ScaleAction::None);
    }
}
