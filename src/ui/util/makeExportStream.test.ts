import { assert, test, vi } from "vitest";
import { nextBatchRows } from "./makeExportStream.ts";

// (It would start the worker.)
vi.mock("./toWorker.ts", () => ({ toWorker: () => {} }));

test("rows are read about 4 MB at a time, whatever their size", () => {
	const mb = 1024 * 1024;
	// Small ones: more and more at once, up to a limit
	assert.strictEqual(nextBatchRows(8, 8 * 200), 32);
	assert.strictEqual(nextBatchRows(4000, 4000 * 200), 5000);
	// Replays of a MB each
	assert.strictEqual(nextBatchRows(8, 8 * mb), 4);
	// One row bigger than a batch, and empty ones
	assert.strictEqual(nextBatchRows(1, 40 * mb), 1);
	assert.strictEqual(nextBatchRows(8, 0), 32);
});
