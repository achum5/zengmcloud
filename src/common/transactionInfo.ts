import type { LogEventType } from "./types.ts";
import { isCollegeEvent } from "./college.ts";

export const categories = {
	award: {
		text: "Awards",
		className: "bg-warning",
	},
	draft: {
		text: "Draft",
		className: "bg-darkblue",
	},
	league: {
		text: "League",
		className: "bg-secondary",
	},
	injury: {
		text: "Injuries",
		className: "bg-danger",
	},
	playerFeat: {
		text: "Player Feats",
		className: "bg-info",
	},
	playoffs: {
		text: "Playoffs",
		className: "bg-orange",
	},
	rare: {
		text: "Rare Events",
		className: "bg-dark",
	},
	transaction: {
		text: "Transactions",
		className: "bg-success",
	},
	frontOffice: {
		text: "Front Office",
		className: "bg-primary",
	},
	rumor: {
		text: "Rumors",
		className: "bg-rumor",
	},
	team: {
		text: "Teams",
		className: "bg-light",
	},
};

export const types: Partial<
	Record<
		LogEventType,
		{
			text: string;
			category: keyof typeof categories;
		}
	>
> = {
	injured: {
		text: "Injury",
		category: "injury",
	},
	healed: {
		text: "Recovery",
		category: "injury",
	},
	playerFeat: {
		text: "Player Feat",
		category: "playerFeat",
	},
	playoffs: {
		text: "Playoffs",
		category: "playoffs",
	},
	madePlayoffs: {
		text: "Playoffs",
		category: "playoffs",
	},
	freeAgent: {
		text: "Free Agent",
		category: "transaction",
	},
	collegePortal: {
		text: "Transfer Portal",
		category: "transaction",
	},
	collegeRealign: {
		text: "Conference",
		category: "team",
	},
	frontOffice: {
		text: "Front Office",
		category: "frontOffice",
	},
	rumor: {
		text: "Rumor",
		category: "rumor",
	},
	reSigned: {
		text: "Re-signing",
		category: "transaction",
	},
	release: {
		text: "Released",
		category: "transaction",
	},
	contract: {
		text: "Contract",
		category: "transaction",
	},
	retired: {
		text: "Retirement",
		category: "transaction",
	},
	trade: {
		text: "Trade",
		category: "transaction",
	},
	award: {
		text: "Award",
		category: "award",
	},
	hallOfFame: {
		text: "Hall of Fame",
		category: "award",
	},
	retiredJersey: {
		text: "Jersey Retirement",
		category: "award",
	},
	tradingCard: {
		text: "Trading Card",
		category: "league",
	},
	ageFraud: {
		text: "Fraud",
		category: "rare",
	},
	sisyphusTeam: {
		text: "Sisyphus Mode",
		category: "rare",
	},
	tragedy: {
		text: "Tragic Death",
		category: "rare",
	},
	teamContraction: {
		text: "Contraction",
		category: "team",
	},
	teamExpansion: {
		text: "Expansion",
		category: "team",
	},
	teamLogo: {
		text: "New Logo",
		category: "team",
	},
	teamRelocation: {
		text: "Relocation",
		category: "team",
	},
	teamRename: {
		text: "Rename",
		category: "team",
	},
	gameAttribute: {
		text: "League",
		category: "league",
	},
	draft: {
		text: "Draft",
		category: "draft",
	},
	draftLottery: {
		text: "Draft Lottery",
		category: "draft",
	},
	newLeague: {
		text: "New League",
		category: "league",
	},
	luxuryTax: {
		text: "Luxury Tax",
		category: "team",
	},
	luxuryTaxDist: {
		text: "Luxury Tax Dist",
		category: "team",
	},
	minPayroll: {
		text: "Minimum Payroll",
		category: "team",
	},
};

// An event's badge. A school's signing (the college level's, a "freeAgent"
// event as the pros') is a recruit's, a walk-on's, or a transfer's from the
// school in its second tid.
export const typeInfoOf = (event: {
	type: LogEventType;
	tids?: readonly number[];
	college?: { walkOn?: true };
}) => {
	const info = types[event.type];
	if (info && event.type === "freeAgent" && isCollegeEvent(event)) {
		return {
			...info,
			text:
				(event.tids?.length ?? 0) > 1
					? "Transfer"
					: event.college?.walkOn
						? "Walk-on"
						: "Recruit",
		};
	}
	return info;
};
