import { assert, test, vi } from "vitest";

test("only the court worker inherits the Barn flat-floor override", async () => {
	try {
		for (const search of ["", "?barnDeck=1&other=ignored", "?barnDeck=0"]) {
			const enabled = search !== "?barnDeck=0";
			vi.resetModules();
			vi.stubGlobal("bbgmVersion", "test");
			vi.stubGlobal("location", {
				search,
			});
			const { workerScript } = await import("./here.ts");
			const url = new URL(workerScript("court"), "https://example.org");
			assert.equal(url.search, enabled ? "" : "?barnDeck=0");
			assert.equal(new URL(workerScript("heads"), url).search, "");

			// The worker imports its own modules with its own location.
			vi.resetModules();
			vi.stubGlobal("location", url);
			const { barnDeckFor } = await import("./bowlData.ts");
			assert.equal(Boolean(barnDeckFor("barn")), enabled);
			assert.isUndefined(barnDeckFor("iowa"));
		}
	} finally {
		vi.unstubAllGlobals();
		vi.resetModules();
	}
});
