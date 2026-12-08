import { assert, test, vi } from "vitest";
import type {
	MenuItemHeader,
	MenuItemLink,
	MenuItemText,
} from "../../common/types.ts";
import { forCollegeSide, getText } from "./menuItemLinks.ts";

// (The menu's onClick items talk to the worker; none is clicked here.)
vi.mock("./toWorker.ts", () => ({ default: () => {}, toWorker: () => {} }));

const { hiddenForLeagueType, menuItems } = await import("./menuItems.tsx");

// The menu's visible link names, header by header, on one side of a pro
// league running its college level.
const sideMenu = (collegeSideTid: number | undefined) => {
	const out: Record<string, string[]> = {};
	for (const item of menuItems) {
		const header = forCollegeSide(item, collegeSideTid);
		if (header?.type !== "header") {
			continue;
		}
		out[header.long] = (header as MenuItemHeader).children
			.map((child) =>
				forCollegeSide<MenuItemLink | MenuItemText>(child, collegeSideTid),
			)
			.filter(
				(child): child is MenuItemLink =>
					child?.type === "link" &&
					!child.commandPaletteOnly &&
					!hiddenForLeagueType(child, false, true),
			)
			.map((child) => String(getText(child.text)));
	}
	return out;
};

test("the college side's menu has college pages where their pro twins sit, and no pro-only ones", () => {
	const college = sideMenu(100000);
	assert.isUndefined(college.College);
	assert.isUndefined(college.Trivia);
	assert.includeMembers(college.League!, ["Tournament", "Top 25"]);
	assert.notInclude(college.League!, "Playoffs");
	assert.deepEqual(college.Players!.slice(0, 2), [
		"Recruiting",
		"Stay or Leave",
	]);
	for (const pro of [
		"Free Agents",
		"Trade",
		"Trading Block",
		"Trade Proposals",
		"Saved Trades",
		"Draft",
		"Trading Cards",
	]) {
		assert.notInclude(college.Players!, pro);
	}
	// The college book (sportsbook/college).
	assert.include(college.Stats!, "Sportsbook");
	for (const pro of ["Expansion Draft", "Fantasy Draft", "Switch Team"]) {
		assert.notInclude(college.Tools!, pro);
	}
	assert.include(college.Tools!, "Switch School");
});

test("the pro side's menu keeps its pro pages and has no college-side-only ones", () => {
	const pro = sideMenu(undefined);
	assert.include(pro.Players!, "Free Agents");
	assert.include(pro.Players!, "Trade");
	assert.notInclude(pro.Players!, "Stay or Leave");
	assert.notInclude(pro.League!, "Top 25");
	// (Nothing college on the pro side: the switch is the way over.)
	assert.isUndefined(pro.College);
	assert.notInclude(pro.Tools!, "Switch School");
});

test("the League menu and its League pages take the league's own name on each side", async () => {
	const { local } = await import("./local.ts");
	local.setState({ leagueName: "NBA", collegeLeagueName: "NCAA" });
	try {
		const pro = sideMenu(undefined);
		assert.isUndefined(pro.League);
		assert.include(pro.NBA!, "Standings");
		assert.include(pro.Stats!, "NBA Leaders");
		assert.include(pro.Stats!, "NBA Stats");
		const college = sideMenu(100000);
		assert.include(college.NCAA!, "Tournament");
		assert.include(college.Stats!, "NCAA Leaders");
	} finally {
		local.setState({ leagueName: "", collegeLeagueName: "" });
	}
	assert.include(sideMenu(undefined).Stats!, "League Leaders");
});

test("Power Rankings opens the efficiency ratings on the college side, branded there only", async () => {
	const { local } = await import("./local.ts");
	local.setState({
		collegeBrands: {
			efficiencyRatings: { name: "KenPom", imgURL: "https://x/kenpom.png" },
		},
	});
	const pr = (collegeSideTid: number | undefined) =>
		menuItems
			.flatMap((item) => (item.type === "header" ? item.children : [item]))
			.map((item) => forCollegeSide(item, collegeSideTid))
			.find(
				(item): item is MenuItemLink =>
					item?.type === "link" && item.active?.("powerRankings") === true,
			)!;
	assert.strictEqual(pr(100000).text, "KenPom");
	assert.deepEqual(pr(100000).path, ["power_rankings", "current", "college"]);
	assert.strictEqual(pr(undefined).text, "Power Rankings");
	assert.deepEqual(pr(undefined).path, ["power_rankings"]);
	assert.notInclude(sideMenu(100000).League!, "Efficiency Ratings");
	local.setState({ collegeBrands: undefined });
});
