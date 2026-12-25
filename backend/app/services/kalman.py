"""Pure, I/O-free 1D Kalman filter for occupancy smoothing."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class KalmanState:
    """Immutable 1D Kalman filter state (estimate x_hat and variance P)."""

    estimate: float
    variance: float


def kalman_step(
    state: KalmanState,
    measurement: float,
    *,
    q: float,
    r: float,
) -> KalmanState:
    """Execute one 1D random-walk Kalman predict/update step.

    Equations:
        P_prior = P + Q
        K = P_prior / (P_prior + R)
        x_hat = max(0.0, x_hat_prior + K * (z - x_hat_prior))
        P = (1 - K) * P_prior
    """
    if state.variance <= 0.0:
        raise ValueError("Kalman state variance P must be strictly positive")
    if q <= 0.0:
        raise ValueError("Process noise Q must be strictly positive")
    if r <= 0.0:
        raise ValueError("Measurement noise R must be strictly positive")

    p_prior = state.variance + q
    gain = p_prior / (p_prior + r)
    estimate = max(0.0, state.estimate + gain * (measurement - state.estimate))
    variance = (1.0 - gain) * p_prior
    return KalmanState(estimate=estimate, variance=variance)


class KalmanFilter1D:
    """Configured 1D Kalman filter supporting in-order and late-event updates."""

    def __init__(
        self,
        *,
        q: float,
        r: float,
        late_r_multiplier: float = 4.0,
    ) -> None:
        if q <= 0.0:
            raise ValueError("q must be strictly positive")
        if r <= 0.0:
            raise ValueError("r must be strictly positive")
        if late_r_multiplier < 1.0:
            raise ValueError("late_r_multiplier must be >= 1.0")
        self._q = q
        self._r = r
        self._late_r = r * late_r_multiplier

    @property
    def q(self) -> float:
        return self._q

    @property
    def r(self) -> float:
        return self._r

    @property
    def late_r(self) -> float:
        return self._late_r

    def update(self, state: KalmanState, measurement: float) -> KalmanState:
        """Apply an in-order per-event Kalman update using R."""
        return kalman_step(state, measurement, q=self._q, r=self._r)

    def update_late(self, state: KalmanState, measurement: float) -> KalmanState:
        """Apply a single post-batch late-event correction using R_late without rewinding."""
        return kalman_step(state, measurement, q=self._q, r=self._late_r)
