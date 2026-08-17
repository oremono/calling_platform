"""Redis key naming, kept in one place so API and worker never drift.

Layout:
  call:{id}          hash    live call state (source of truth while active)
  call:{id}:events   list    JSON state-transition history
  active:{api_key}   set     call ids currently in a non-terminal state
  active:all         set     all currently active call ids (for metrics)
  cps:{api_key}:{s}  string  fixed-window calls-per-second counter
  cps:all:{s}        string  global calls-per-second counter (for metrics)
  dirty_calls        set     call ids with unflushed changes for the persister
  counter:total      string  total calls ever created
  counter:uploads    string  completed recording uploads
  apikeys            set     cache of valid API keys
  channel calls:{id} pubsub  real-time events for websocket fan-out
"""


def call(call_id: str) -> str:
    return f"call:{call_id}"


def call_events(call_id: str) -> str:
    return f"call:{call_id}:events"


def active(api_key: str) -> str:
    return f"active:{api_key}"


ACTIVE_ALL = "active:all"
DIRTY = "dirty_calls"
TOTAL = "counter:total"
UPLOADS = "counter:uploads"
APIKEYS = "apikeys"


def cps(api_key: str, epoch_second: int) -> str:
    return f"cps:{api_key}:{epoch_second}"


def cps_all(epoch_second: int) -> str:
    return f"cps:all:{epoch_second}"


def channel(call_id: str) -> str:
    return f"calls:{call_id}"
