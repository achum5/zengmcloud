import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import type { keepSoundAwake as Keep } from "./context.ts";

// A PHONE'S SOUND, as WebKit has it (see context.ts): it can be taken away
// (interrupted), come back stood still while it says it is running, or never
// start again.
class PhoneSound {
	static made: PhoneSound[] = [];
	state = "suspended";
	currentTime = 0;
	// (Says it is running, and isn't: till it is stopped and started again.)
	stuck = false;
	// (Won't start again at all.)
	dead = false;
	did: string[] = [];
	constructor() {
		PhoneSound.made.push(this);
	}
	async resume() {
		this.did.push("resume");
		if (!this.dead) {
			this.stuck = false;
			this.state = "running";
		}
	}
	async suspend() {
		this.did.push("suspend");
		this.state = "suspended";
	}
	async close() {
		this.state = "closed";
	}
}

const on = new Map<string, Set<() => void>>();
const doc = {
	visibilityState: "visible",
	addEventListener(k: string, f: () => void) {
		on.set(k, (on.get(k) ?? new Set()).add(f));
	},
	removeEventListener(k: string, f: () => void) {
		on.get(k)?.delete(f);
	},
};
const say = (k: string) => {
	for (const f of on.get(k) ?? []) {
		f();
	}
};
// (The page's clock and the sound's run on together.)
const run = (ms: number) => {
	for (let t = 0; t < ms; t += 50) {
		for (const c of PhoneSound.made) {
			if (c.state === "running" && !c.stuck) {
				c.currentTime += 0.05;
			}
		}
		vi.advanceTimersByTime(50);
	}
};
const see = (state: "visible" | "hidden") => {
	doc.visibilityState = state;
	say("visibilitychange");
};

describe("game sound: a phone's, taken away and given back", () => {
	const session = { type: "auto" };
	let wake: () => AudioContext | undefined;
	let keep: typeof Keep;
	const phone = () => PhoneSound.made.at(-1)!;

	beforeEach(async () => {
		vi.useFakeTimers();
		vi.resetModules();
		PhoneSound.made = [];
		on.clear();
		doc.visibilityState = "visible";
		session.type = "auto";
		vi.stubGlobal("AudioContext", PhoneSound);
		vi.stubGlobal("document", doc);
		vi.stubGlobal("navigator", { audioSession: session });
		const { setSound } = await import("./setting.ts");
		setSound(true);
		const context = await import("./context.ts");
		wake = context.wakeSound;
		keep = context.keepSoundAwake;
	});
	afterEach(() => {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	test("out of sight: told to stop even when a call has it, and started again after", () => {
		wake();
		keep();
		run(1000);
		phone().state = "interrupted";
		see("hidden");
		assert.strictEqual(phone().did.at(-1), "suspend");
		run(5000);
		see("visible");
		assert.strictEqual(phone().state, "running");
	});

	test("says it is running and stands still: stopped and started again", () => {
		wake();
		keep();
		run(2000);
		phone().did = [];
		run(5000);
		assert.deepEqual(phone().did, []);
		phone().stuck = true;
		run(2000);
		assert.deepEqual(phone().did, ["suspend", "resume"]);
		const was = phone().currentTime;
		run(1000);
		assert.isAbove(phone().currentTime, was);
	});

	test("one that never starts again: another in its place at a tap", () => {
		wake();
		keep();
		run(1000);
		phone().dead = true;
		phone().state = "suspended";
		say("pointerdown");
		say("pointerup");
		say("touchend");
		assert.strictEqual(PhoneSound.made.length, 1);
		run(1500);
		say("pointerdown");
		say("touchend");
		assert.strictEqual(PhoneSound.made.length, 2);
		assert.strictEqual(PhoneSound.made[0]!.state, "closed");
		assert.strictEqual(phone().state, "running");
		// (One that goes is left alone, however much is tapped.)
		for (let k = 0; k < 10; k++) {
			run(1500);
			say("pointerdown");
		}
		assert.strictEqual(PhoneSound.made.length, 2);
	});

	test("whether its clock moves: by its time, not by what it says", async () => {
		const { ClockWatch } = await import("./context.ts");
		const c = new PhoneSound();
		const of = c as unknown as AudioContext;
		const clock = new ClockWatch();
		assert.isFalse(clock.moves(of, 0));
		c.state = "running";
		assert.isTrue(clock.moves(of, 10));
		// (Two frames in one buffer of it: still moving.)
		assert.isTrue(clock.moves(of, 40));
		assert.isFalse(clock.moves(of, 400));
		c.currentTime = 1;
		assert.isTrue(clock.moves(of, 410));
		c.state = "interrupted";
		assert.isFalse(clock.moves(of, 420));
	});

	test("the last court gone: asleep, and the phone's own music let be - not between two", () => {
		wake();
		let stop = keep();
		assert.strictEqual(session.type, "playback");
		run(1000);
		stop();
		run(500);
		wake();
		stop = keep();
		run(5000);
		assert.strictEqual(phone().state, "running");
		stop();
		run(3000);
		assert.strictEqual(phone().state, "suspended");
		assert.strictEqual(session.type, "auto");
	});
});
