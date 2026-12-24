import { shallow } from "zustand/shallow";
import { expect, test } from "vitest";
import type { MpLiveBroadcast } from "../../common/types.ts";
import { liveBroadcastAt, liveBroadcastOf } from "./useLiveBroadcast.ts";

const live: MpLiveBroadcast = {
	active: true,
	gid: 7,
	isBroadcaster: false,
	startedAt: 1,
	cursor: 100,
	paused: false,
	gameOver: false,
	view: "clock",
	recvAt: 5,
};
const later = { ...live, cursor: 104, recvAt: 9 };

test("a game moving on is the same broadcast to whoever asks which it is", () => {
	expect(
		shallow(
			liveBroadcastOf({ mpLiveBroadcast: live }),
			liveBroadcastOf({ mpLiveBroadcast: later }),
		),
	).toBe(true);
	expect(
		shallow(
			liveBroadcastOf({ mpLiveBroadcast: live }),
			liveBroadcastOf({ mpLiveBroadcast: { ...later, gid: 8 } }),
		),
	).toBe(false);
	expect(liveBroadcastOf({ mpLiveBroadcast: undefined })).toBeUndefined();
});

test("where it has got to is only for what goes by it", () => {
	const at = (mpLiveBroadcast: MpLiveBroadcast, asked: boolean) =>
		liveBroadcastAt({ mpLiveBroadcast }, asked);
	expect(at(later, true).cursor).toBe(104);
	expect(shallow(at(live, true), at(later, true))).toBe(false);
	expect(shallow(at(live, false), at(later, false))).toBe(true);
});
