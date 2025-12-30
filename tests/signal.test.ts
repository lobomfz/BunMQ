import { afterEach, describe, expect, mock, test } from "bun:test";
import { Signal } from "../src/signal";

describe("Signal", () => {
  afterEach(() => {
    Signal.clear();
  });

  test("subscribe returns unsubscribe function", () => {
    const listener = mock(() => {});

    const unsub = Signal.subscribe("queue1", listener);

    expect(typeof unsub).toBe("function");
  });

  test("emit calls all subscribers for queue", () => {
    const listener1 = mock(() => {});
    const listener2 = mock(() => {});

    Signal.subscribe("queue1", listener1);
    Signal.subscribe("queue1", listener2);

    Signal.emit("queue1");

    expect(listener1).toHaveBeenCalledTimes(1);
    expect(listener2).toHaveBeenCalledTimes(1);
  });

  test("emit does not affect different queues", () => {
    const listener1 = mock(() => {});
    const listener2 = mock(() => {});

    Signal.subscribe("queue1", listener1);
    Signal.subscribe("queue2", listener2);

    Signal.emit("queue1");

    expect(listener1).toHaveBeenCalledTimes(1);
    expect(listener2).not.toHaveBeenCalled();
  });

  test("unsubscribe removes listener", () => {
    const listener = mock(() => {});

    const unsub = Signal.subscribe("queue1", listener);
    unsub();

    Signal.emit("queue1");

    expect(listener).not.toHaveBeenCalled();
  });

  test("emit with no subscribers is no-op", () => {
    expect(() => Signal.emit("queue1")).not.toThrow();
  });

  test("clear removes all subscribers", () => {
    const listener1 = mock(() => {});
    const listener2 = mock(() => {});

    Signal.subscribe("queue1", listener1);
    Signal.subscribe("queue2", listener2);

    Signal.clear();

    Signal.emit("queue1");
    Signal.emit("queue2");

    expect(listener1).not.toHaveBeenCalled();
    expect(listener2).not.toHaveBeenCalled();
  });
});
