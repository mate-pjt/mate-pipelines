"""원천 HTTP와 독립적으로 lease를 갱신하고 확인 불가 시 신규 호출을 막는다."""

from threading import Event, Lock, Thread
from time import monotonic

from mate_pipelines.backfill.bound_contract import instant_ns


class BoundExecutionStopped(RuntimeError):
    """만료·불확실·로컬 예산 소진은 원천 실패가 아니다."""


class BoundLease:
    """서버 최초 hard와 task1800초 예산을 연장하지 않는 독립 heartbeat다."""

    def __init__(self, *, context, progress, request_started, task_started, fetch_progress,
                 renew, clock=monotonic):
        """요청 시작 단조시각으로 RTT를 모두 차감해 보수적인 로컬 마감을 만든다."""
        self.context, self.fetch_progress, self.renew, self.clock = context, fetch_progress, renew, clock
        self._lock, self._stop, self._io = Lock(), Event(), Lock()
        self._thread = None
        self._hard = task_started + 1800
        self._read_deadline = task_started + 1800
        self._lease = 0.0
        self._known = False
        self._progress = progress
        self.update(progress, request_started)

    def update(self, data, request_started):
        """응답이 VALID일 때만 실행 허가를 갱신하며 원래 hard는 최소값으로 고정한다."""
        as_of = instant_ns(data["asOf"])
        hard = request_started + (instant_ns(self.context.claim.processing_deadline_at) - as_of) / 1e9
        expiry = request_started + (instant_ns(data["lease"]["currentLeaseExpiresAt"]) - as_of) / 1e9
        with self._lock:
            self._hard = min(self._hard, hard)
            self._lease = expiry
            self._progress = data
            self._known = (
                data["currentValidity"] == "VALID" and data["isCurrentAttempt"] and data["targetStatus"] == "RUNNING"
            )

    def check(self, *, final=False):
        """종료용30초 여유는 보존하되 만료 owner로 terminal도 쓰지 않는다."""
        with self._lock:
            deadline = min(self._lease, self._hard if final else self._hard - 30)
            if not self._known or self._stop.is_set() or self.clock() >= deadline:
                raise BoundExecutionStopped("Bound execution permission is unavailable")

    def reconcile(self):
        """서버 사실을 한 번 새로 확인하며 실패 즉시 다음 원천·접수를 중단한다."""
        with self._io:
            with self._lock:
                if self._stop.is_set() or self.clock() >= self._read_deadline:
                    raise BoundExecutionStopped("Bound reconciliation deadline reached")
            started = self.clock()
            try:
                data = self.fetch_progress()
                self.update(data, started)
                return data
            except Exception:
                with self._lock:
                    self._known = False
                raise

    def heartbeat_once(self):
        """서버 next sequence만 갱신하고 유실 시 최대3회 진행 조회로 같은 소유권을 조정한다."""
        with self._io:
            self._heartbeat_locked()

    def _heartbeat_locked(self):
        """진행 조회와 갱신 응답을 직렬화해 늦은 응답으로 새 lease를 되돌리지 않는다."""
        self.check(final=True)
        with self._lock:
            sequence = self._progress["lease"]["nextRenewalSequence"]
        if sequence is None:
            with self._lock:
                self._known = False
            return
        try:
            self.renew(sequence)
        except Exception:
            with self._lock:
                self._known = False
        for _ in range(3):
            with self._lock:
                deadline = min(self._lease, self._hard)
            if self._stop.is_set() or self.clock() >= deadline:
                break
            started = self.clock()
            try:
                data = self.fetch_progress()
                self.update(data, started)
                return
            except Exception:
                with self._lock:
                    self._known = False
        with self._lock:
            self._known = False

    def _run(self):
        """짧은 서버 lease도 만료 전에 갱신하며 background 예외를 조용한 성공으로 숨기지 않는다."""
        while not self._stop.is_set():
            with self._lock:
                delay = min(30.0, max(0.0, min(self._lease, self._hard) - self.clock()) / 3)
            if delay <= 0 or self._stop.wait(delay):
                return
            try:
                self.heartbeat_once()
                self.check(final=True)
            except Exception:
                with self._lock:
                    self._known = False
                return

    def __enter__(self):
        """task 실행 중에만 daemon을 시작하고 DAG import에는 thread를 만들지 않는다."""
        self.check(final=True)
        self._thread = Thread(target=self._run, name="range-lease", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_):
        """신규 갱신을 중단하고 진행 중 요청의 반환을 제한된 시간만 기다린다."""
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=11)

    def pause(self, seconds):
        """대기 중에도 heartbeat를 유지하며 새로운 source 호출 전에 원 deadline을 재검산한다."""
        self.check()
        self._stop.wait(seconds)
        self.check()
