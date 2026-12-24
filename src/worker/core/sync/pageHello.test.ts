// THE PAGE'S HELLO AS IT LOADS. The loading screen waits on "ping" (then on
// "init") before the game shows. Captured as league changes, both went
// through every shared-league check - stillSyncOwner, catching up to the
// room, a server round trip, the upload after - so a page opened beside
// another tab of a shared league sat on "Loading backend..." for as long as
// those took. Neither changes the league.

import { assert, describe, test } from "vitest";
import { isChangesetSuppressedCall } from "./skipCapture.ts";

describe("the page's hello as it loads", () => {
	test("ping and init skip capture, so no sync check stands before the loading screen", () => {
		assert.isTrue(isChangesetSuppressedCall("main", "ping"));
		assert.isTrue(isChangesetSuppressedCall("main", "init"));
	});
});
