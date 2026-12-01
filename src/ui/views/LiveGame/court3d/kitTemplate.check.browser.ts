import { assert, test } from "vitest";
import { templateSeen } from "./kitArt.ts";
import { seenOnHim } from "./kitTemplate.ts";

// The template's pixels that show on a player, as kept (kitSeen.data.ts),
// are those seenOnHim makes: a change to the sculptor that moves them makes
// a new template - and every picture painted on the old one is still read
// by the old one, unless it is made again from seenOnHim on purpose.
test("the kept template is the one the sculptor makes", async () => {
	const made = await seenOnHim();
	const kept = templateSeen();
	let differ = 0;
	for (let i = 0; i < kept.length; i++) {
		differ += made[i] === kept[i] ? 0 : 1;
	}
	assert.strictEqual(differ, 0);
}, 300000);
