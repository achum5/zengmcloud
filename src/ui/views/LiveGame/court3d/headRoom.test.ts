import type { FaceConfig } from "facesjs";
import { afterEach, assert, beforeEach, test, vi } from "vitest";

// (Each head kept on the device already: read back, none made.)
vi.mock("./headStore.ts", () => ({
	headPlace: async () => ({}),
	storedHead: async () => ({ meshes: [] }),
	storeHead: () => undefined,
}));

const { loadHeadDeep } = await import("./faces.ts");
const { holdSize, letGoHeld } = await import("./held.ts");

beforeEach(() => {
	vi.stubGlobal("matchMedia", () => ({ matches: true }));
});
afterEach(() => {
	vi.unstubAllGlobals();
});

const face = {} as FaceConfig;
const ask = (rank: number, far?: boolean) =>
	loadHeadDeep(face, undefined, false, false, true, true, rank, undefined, far);

test("on a phone out of room for close-up parts, the crew's heads come in without them; the men's as ever", async () => {
	assert.isNotOk((await ask(2))!.far);
	assert.isTrue((await ask(2, true))!.far);
	const full = {};
	holdSize("heads", full, 60 * 2 ** 20, full);
	assert.isTrue((await ask(2))!.far);
	assert.isNotOk((await ask(1))!.far);
	letGoHeld(full);
	assert.isNotOk((await ask(2))!.far);
});
