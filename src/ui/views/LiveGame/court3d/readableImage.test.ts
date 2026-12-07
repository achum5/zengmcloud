import { assert, test } from "vitest";
import { mirrorOf } from "./readableImage.ts";

test("an ImgBB logo has its copy in bbgmhistoric", () => {
	assert.strictEqual(
		mirrorOf("https://i.ibb.co/FVBSdzj/bos1997.png"),
		"https://raw.githubusercontent.com/achum5/bbgmhistoric/main/logos/ibb/FVBSdzj/bos1997.png",
	);
});

test("other pictures have none", () => {
	assert.strictEqual(mirrorOf("https://i.imgur.com/H94UWlD.png"), undefined);
	assert.strictEqual(mirrorOf("/img/logos-primary/BOS.svg"), undefined);
	assert.strictEqual(mirrorOf("https://ibb.co/FVBSdzj"), undefined);
	assert.strictEqual(
		mirrorOf("https://i.ibb.co/FVBSdzj/bos1997.png?x=1"),
		undefined,
	);
});
