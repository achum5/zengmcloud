import { orderBy } from "../../../common/utils.ts";
import type { TreeAsset } from "../../../worker/util/tradeTree.ts";

// A TRADE TREE AS LINES OF A LIST: one line an asset, top to bottom, each
// with the lines of the tree drawn in front of it. What came back for an
// asset sits right under it; assets of one branch that went in the same deal
// sit together, with what came back once, under the last of them; picks not
// used yet share a line.

// What is drawn in front of a line at each level it is under: past it
// ("through"), to it and on down ("tee"), to it and no further ("elbow").
export type TreeLine = "none" | "through" | "tee" | "elbow";

export type TreeRow = {
	assets: [TreeAsset, ...TreeAsset[]];
	lines: TreeLine[];
	// Went in a deal that another branch shows what came back for.
	elsewhere: boolean;
};

// Soonest first, then by round. (A fantasy or expansion draft's have no year,
// and that draft is always the next one.)
const soonest = (picks: TreeAsset[]) =>
	orderBy(picks, [
		({ pick }) => (typeof pick?.season === "number" ? pick.season : 0),
		({ pick }) => pick?.round ?? 0,
	]);

const dealOf = (asset: TreeAsset) =>
	asset.end.type === "traded"
		? asset.end.trade.eid
		: asset.end.type === "tradedWith"
			? asset.end.eid
			: undefined;

export const treeRows = (
	got: TreeAsset[],
	above: TreeLine[] = [],
	root = true,
): TreeRow[] => {
	// Together what went together, in the order it came.
	const groups: { rows: TreeRow["assets"][]; kids?: TreeAsset[] }[] = [];
	const byDeal = new Map<number, (typeof groups)[number]>();
	const unused: TreeAsset[] = [];
	for (const asset of got) {
		if (asset.end.type === "pick") {
			unused.push(asset);
			continue;
		}
		const deal = dealOf(asset);
		let group = deal === undefined ? undefined : byDeal.get(deal);
		if (!group) {
			group = { rows: [], kids: deal === undefined ? [] : undefined };
			groups.push(group);
			if (deal !== undefined) {
				byDeal.set(deal, group);
			}
		}
		group.rows.push([asset]);
		if (asset.end.type === "traded") {
			group.kids = asset.end.trade.got;
		}
	}
	if (unused.length > 0) {
		groups.push({ rows: [soonest(unused) as TreeRow["assets"]], kids: [] });
	}

	const out: TreeRow[] = [];
	for (const [i, group] of groups.entries()) {
		const lastGroup = i === groups.length - 1;
		for (const [j, assets] of group.rows.entries()) {
			const lastRow = j === group.rows.length - 1;
			out.push({
				assets,
				lines: root ? [] : [...above, lastGroup && lastRow ? "elbow" : "tee"],
				elsewhere: group.kids === undefined,
			});
		}
		out.push(
			...treeRows(
				group.kids ?? [],
				root ? [] : [...above, lastGroup ? "none" : "through"],
				false,
			),
		);
	}
	return out;
};

// What is left of it all: the players still on the team, best first, and the
// picks it still holds.
export const treeLeft = (got: TreeAsset[]) => {
	const players: TreeAsset[] = [];
	const picks: TreeAsset[] = [];
	const visit = (assets: TreeAsset[]) => {
		for (const asset of assets) {
			if (asset.end.type === "still") {
				players.push(asset);
			} else if (asset.end.type === "pick") {
				picks.push(asset);
			} else if (asset.end.type === "traded") {
				visit(asset.end.trade.got);
			}
		}
	};
	visit(got);
	players.sort((a, b) => (b.stat ?? 0) - (a.stat ?? 0));
	return { players, picks: soonest(picks) };
};
