package dkv;

import static dkv.Assert.check;
import static dkv.Assert.eq;
import static dkv.Assert.test;

public final class VectorClockTest {

    public static void run() {
        Assert.section("consistency (vector clocks and reconciliation)");

        test("increment produces a descendant", () -> {
            VectorClock a = new VectorClock().increment("n1");
            VectorClock b = a.increment("n1");
            eq(VectorClock.Order.BEFORE, a.compare(b), "a happened before b");
            eq(VectorClock.Order.AFTER, b.compare(a), "b happened after a");
        });

        test("independent writes are concurrent", () -> {
            VectorClock base = new VectorClock().increment("n1");
            VectorClock x = base.increment("n2");
            VectorClock y = base.increment("n3");
            eq(VectorClock.Order.CONCURRENT, x.compare(y), "sibling writes must be concurrent");
        });

        test("merge dominates both inputs", () -> {
            VectorClock x = new VectorClock().increment("n1").increment("n2");
            VectorClock y = new VectorClock().increment("n2").increment("n2").increment("n3");
            VectorClock m = x.merge(y);
            eq(VectorClock.Order.AFTER, m.compare(x), "merge must dominate x");
            eq(VectorClock.Order.AFTER, m.compare(y), "merge must dominate y");
        });

        test("encode and parse round-trip", () -> {
            VectorClock c = new VectorClock().increment("n1").increment("n1").increment("n2");
            eq("n1:2,n2:1", c.encode(), "canonical encoding");
            eq(c, VectorClock.parse(c.encode()), "round-trip");
            eq(new VectorClock(), VectorClock.parse("-"), "empty clock encodes as -");
        });

        test("causally newer version wins regardless of arrival order", () -> {
            VersionedValue older = new VersionedValue("v1", new VectorClock().increment("n1"), 100, false);
            VersionedValue newer = new VersionedValue("v2", older.clock.increment("n2"), 50, false);
            eq("v2", VersionedValue.reconcile(older, newer).value, "descendant wins");
            eq("v2", VersionedValue.reconcile(newer, older).value, "and merge is order independent");
        });

        test("concurrent versions resolve last-writer-wins, identically on every replica", () -> {
            VectorClock base = new VectorClock().increment("n1");
            VersionedValue a = new VersionedValue("from-n2", base.increment("n2"), 200, false);
            VersionedValue b = new VersionedValue("from-n3", base.increment("n3"), 300, false);
            eq("from-n3", VersionedValue.reconcile(a, b).value, "later timestamp wins");
            eq(VersionedValue.reconcile(a, b).value, VersionedValue.reconcile(b, a).value,
                    "resolution must not depend on which replica does the merge");
        });

        test("ties break deterministically", () -> {
            VectorClock base = new VectorClock().increment("n1");
            VersionedValue a = new VersionedValue("aaa", base.increment("n2"), 500, false);
            VersionedValue b = new VersionedValue("bbb", base.increment("n3"), 500, false);
            eq(VersionedValue.reconcile(a, b).value, VersionedValue.reconcile(b, a).value,
                    "same millisecond, concurrent clocks: still one stable winner");
        });

        test("tombstones participate in reconciliation", () -> {
            VersionedValue live = new VersionedValue("v", new VectorClock().increment("n1"), 100, false);
            VersionedValue dead = new VersionedValue("", live.clock.increment("n1"), 150, true);
            check(VersionedValue.reconcile(live, dead).deleted, "the delete is causally newer, so it wins");
        });
    }
}
