import { assert, test } from "vitest";
import { collegeAwardShort } from "./college.ts";

// The Awards column's short names for the college awards on a player's list
// (collegeLevel/awards.ts playerAwardTypes, postseason.ts MVPs).
test("college awards get short names, as pros' do", () => {
	const text = (type: string) => collegeAwardShort(type)?.text;
	assert.strictEqual(text("College Player of the Year"), "POY-1");
	assert.strictEqual(text("College Freshman of the Year"), "FOY-1");
	assert.strictEqual(text("First Team All-America"), "AA1");
	assert.strictEqual(text("Third Team College All-Defensive"), "DEF3");
	assert.strictEqual(text("Second Team All-Freshman"), "AF2");
	assert.strictEqual(text("6th Team All-America"), "AA6");
	assert.strictEqual(text("All-CPC Team"), "ALC");
	assert.strictEqual(text("CPC Player of the Year"), "CPOY-1");
	assert.strictEqual(
		text("National Tournament Most Outstanding Player"),
		"MOP",
	);
	assert.strictEqual(text("Coastal Piedmont Tournament MVP"), "CTMVP");
	assert.strictEqual(text("Coral Bay Invitational MVP"), "MVP");
	assert.isTrue(collegeAwardShort("College Player of the Year")!.winner);
	assert.isFalse(collegeAwardShort("First Team All-America")!.winner);
	assert.isUndefined(collegeAwardShort("Won Championship"));
	assert.isUndefined(
		collegeAwardShort("Inducted into the College Hall of Fame"),
	);
});
