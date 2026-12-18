// THE PAGE'S HELLO AS IT LOADS. The loading screen waits on "ping" (then on
// "init") before the game shows. Captured as league changes, both went
// through every shared-league check - stillSyncOwner, catching up to the
// room, a server round trip, the upload after - so a page opened beside
// another tab of a shared league sat on "Loading backend..." for as long as
// those took. Neither changes the league.

import { assert, describe, test } from "vitest";

describe("the page's hello as it loads", () => {
	test("ping and init skip capture, so no sync check stands before the loading screen", async () => {
		const source: string = await import(("node" + ":fs") as any).then(
			(fs: any) =>
				fs.readFileSync(
					new URL("../../index.ts", import.meta.url).pathname,
					"utf8",
				),
		);
		const skipBlock = source.slice(
			source.indexOf("SKIP_CHANGESET_CAPTURE"),
			source.indexOf("const isChangesetSuppressedCall"),
		);
		assert.include(skipBlock, '"ping"');
		assert.include(skipBlock, '"init"');
	});
});
