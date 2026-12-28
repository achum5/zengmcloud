import { assert, describe, test } from "vitest";
import {
	isSimAuthorityLockedCall,
	isSingleGameSimLabel,
	isTimelineAdvanceLabel,
} from "./actionLabels.ts";

describe("isTimelineAdvanceLabel", () => {
	test("a whole day is an advance", () => {
		assert.isTrue(isTimelineAdvanceLabel("playMenu.sim"));
		assert.isTrue(isTimelineAdvanceLabel("playMenu.day"));
		assert.isTrue(isTimelineAdvanceLabel("playMenu.week"));
		assert.isTrue(isTimelineAdvanceLabel("toolsMenu.skipToPlayoffs"));
	});

	// THE REPLAYED GAME. A league-mate's own-game sim published under a label
	// the engine read as a whole-day advance, so when it lost the
	// compare-and-swap to somebody setting a lineup it was thrown away and the
	// device rolled back - and the fence slice it had claimed, never completed,
	// lapsed into crash recovery for the room's next scheduled sim to replay.
	// One game with the rest of the day still to play is a disjoint slice the
	// fence protects; a lost race for it rebases like any edit.
	test("a single game is NOT an advance, however it was drained", () => {
		assert.isFalse(isTimelineAdvanceLabel("actions.liveGame"));
		assert.isFalse(isTimelineAdvanceLabel("actions.simGame"));
		assert.isFalse(isTimelineAdvanceLabel("playMenu.simGame"));
	});

	test("a single game still needs authority to be CALLED", () => {
		// The pre-action guard routes these through the own-game carve-out; the
		// carve-out only exists because the call is locked in the first place.
		assert.isTrue(isSimAuthorityLockedCall("actions", "liveGame"));
		assert.isTrue(isSimAuthorityLockedCall("actions", "simGame"));
		assert.isTrue(isSingleGameSimLabel("playMenu.simGame"));
		assert.isFalse(isSingleGameSimLabel("playMenu.sim"));
	});

	test("an ordinary edit is not an advance", () => {
		assert.isFalse(isTimelineAdvanceLabel("main.updatePlayingTime"));
		assert.isFalse(isTimelineAdvanceLabel("nodot"));
	});

	// A league-mate changed a setting on the one device that was not in charge
	// of simming, got a toast, and went looking for the change on another
	// device. The settings page is every device's to use.
	test("league settings need no sim authority, and are not an advance", () => {
		assert.isFalse(isSimAuthorityLockedCall("main", "updateGameAttributes"));
		assert.isFalse(
			isSimAuthorityLockedCall("main", "updateGameAttributesGodMode"),
		);
		assert.isFalse(isTimelineAdvanceLabel("main.updateGameAttributesGodMode"));
		// What still is: the things that restructure the league or move time.
		assert.isTrue(isSimAuthorityLockedCall("main", "draftLottery"));
		assert.isTrue(isSimAuthorityLockedCall("main", "updateConfsDivs"));
	});
});

describe("League Settings' Apply Team Info", () => {
	// "Shouldn't have to be the sim device to apply Team Info" (Alex 12-09).
	// It derives nothing from the day - names and looks as the file has them -
	// so it goes up as an edit: the fields it changed, rebased on top of a day
	// simmed meanwhile, never thrown away as a stale advance.
	test("any device may apply it, and it is not an advance", () => {
		assert.isFalse(isSimAuthorityLockedCall("main", "applyRealTeamInfoNow"));
		assert.isFalse(isTimelineAdvanceLabel("main.applyRealTeamInfoNow"));
		assert.isFalse(isSimAuthorityLockedCall("main", "applyRealGearNow"));
		assert.isFalse(isTimelineAdvanceLabel("main.applyRealGearNow"));
		assert.isFalse(isSimAuthorityLockedCall("main", "applyRealHandsNow"));
		assert.isFalse(isTimelineAdvanceLabel("main.applyRealHandsNow"));
	});
});

describe("smart CPU trade market, run now", () => {
	// It trades between CPU teams all over the league: only the device in
	// charge of simming runs it, with the room held busy meanwhile.
	test("needs authority", () => {
		assert.isTrue(isSimAuthorityLockedCall("main", "smartMarketNow"));
		assert.isTrue(isTimelineAdvanceLabel("main.smartMarketNow"));
	});
});

describe("college turned on in an existing league", () => {
	// Every school and thousands of players written at once: only the device
	// in charge of simming does it.
	test("needs authority", () => {
		assert.isTrue(isSimAuthorityLockedCall("main", "turnOnCollegeLevel"));
	});
});

describe("recruit stars fixed in an existing college league", () => {
	// Thousands of players rewritten at once: only the device in charge of
	// simming does it, and everyone else gets the players it rewrote.
	test("needs authority", () => {
		assert.isTrue(isSimAuthorityLockedCall("main", "fixCollegeStars"));
		assert.isTrue(isTimelineAdvanceLabel("main.fixCollegeStars"));
	});
});

describe("college classes fitted to the real draft classes", () => {
	// Players rewritten (League Settings' Fix College Classes): only the
	// device in charge of simming does it.
	test("needs authority", () => {
		assert.isTrue(isSimAuthorityLockedCall("main", "fitCollegeClasses"));
		assert.isTrue(isTimelineAdvanceLabel("main.fitCollegeClasses"));
	});
});
