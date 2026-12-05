import { assert, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { planConfs, updateCollegeConfs, updateSchools } from "./manage.ts";
import { makeSchools } from "./setup.ts";

// Manage Confs and Manage Teams for schools: conferences keep their cids
// (their past seasons point at them), a deleted one is kept as retired, an
// added one gets a cid never used, and schools move with them.

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("collegeLevel", true);
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	return { confs, schools };
};

const editsOf = (
	schools: Awaited<ReturnType<typeof setUp>>["schools"],
	cidOf: (cid: number) => number = (cid) => cid,
) =>
	schools.map((s) => ({
		tid: schoolTid(s.sid),
		region: s.region,
		name: s.name,
		abbrev: s.abbrev,
		colors: s.colors,
		pop: s.pop,
		stadiumCapacity: s.stadiumCapacity,
		cid: cidOf(s.cid),
	}));

test("planConfs: kept cids, retired, new cids, order", () => {
	const current = makeSchools().confs.slice(0, 3);
	const [a, b, c] = current;
	const { confs, cidMap } = planConfs(current, [
		{ ...c!, name: "Renamed" },
		{ ...a! },
		// Added in the editor (ManageConfs gives it a cid past every one used).
		{ cid: 7, name: "New One", abbrev: "NEW", tier: 4 },
	]);
	assert.deepEqual(
		confs.map((conf) => conf.name),
		["Renamed", a!.name, "New One", b!.name],
	);
	assert.strictEqual(confs.at(-1)!.cid, b!.cid);
	assert.isTrue(confs.at(-1)!.retired);
	assert.strictEqual(confs[0]!.cid, c!.cid);
	assert.strictEqual(cidMap.get(7), 3);
	assert.strictEqual(confs[2]!.tier, 4);
});

test("updateCollegeConfs: delete a conference, its schools move, it stays retired", async () => {
	const { confs, schools } = await setUp();
	const gone = confs.at(-1)!;
	const to = confs.at(-2)!;
	const movedSids = schools.filter((s) => s.cid === gone.cid).map((s) => s.sid);
	await updateCollegeConfs({
		confs: confs.slice(0, -1).map((conf) => ({ ...conf })),
		schools: editsOf(schools, (cid) => (cid === gone.cid ? to.cid : cid)),
	});
	const after = g.get("collegeConfs")!;
	assert.strictEqual(after.length, confs.length);
	assert.isTrue(after.find((conf) => conf.cid === gone.cid)?.retired);
	for (const sid of movedSids) {
		assert.strictEqual((await idb.cache.schools.get(sid))!.cid, to.cid);
	}
	assert.strictEqual(g.get("schoolInfoCache")[movedSids[0]!]!.cid, to.cid);

	// A school can't be put in the retired conference.
	let thrown;
	try {
		await updateSchools([{ ...editsOf(schools)[0]!, cid: gone.cid }]);
	} catch (error) {
		thrown = error;
	}
	assert.isDefined(thrown);
});

test("updateSchools: names, colors, logo, prestige bounded", async () => {
	const { schools } = await setUp();
	const s = schools[0]!;
	await updateSchools([
		{
			...editsOf([s])[0]!,
			region: "New Town",
			imgURL: " https://example.com/x.png ",
			prestige: "150",
		},
	]);
	const after = (await idb.cache.schools.get(s.sid))!;
	assert.strictEqual(after.region, "New Town");
	assert.strictEqual(after.imgURL, "https://example.com/x.png");
	assert.strictEqual(after.prestige, 100);
	assert.strictEqual(g.get("schoolInfoCache")[s.sid]!.region, "New Town");
});
