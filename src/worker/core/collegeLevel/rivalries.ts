import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import type {
	CollegeRivalry,
	CollegeRivalryWhen,
} from "../../../common/collegeTypes.ts";
import { g } from "../../util/index.ts";

// RIVALRIES, scheduled every season like real ones: two schools in one
// conference play twice, the second time in the last round of league play;
// two in different conferences play every year on their usual weekend
// (November, early December, or the holidays), home and home in turn, or
// at a neutral floor. The built-in ones pair the built-in made-up schools
// as the programs they stand for are paired (no names: real rivalry game
// names are only ever in a School Info file, which can replace the list,
// schoolInfo.ts).

type Row = [string, string, CollegeRivalryWhen?, "neutral"?];

const BUILT_IN: Row[] = [
	// Conference rivals: the finale.
	["DUR", "CHH"],
	["CVL", "BLA"],
	["TAL", "CGB"],
	["BRK", "PAL"],
	["RAL", "WIN"],
	["BLO", "WLA"],
	["ANN", "ELA"],
	["WWD", "LA"],
	["MIN", "MAD"],
	["CHA", "EVA"],
	["EUG", "SEA"],
	["IAC", "LIN"],
	["TUC", "TEM"],
	["LAW", "MAN"],
	["PRO", "SLC"],
	["WAC", "FTW"],
	["HOU", "CIN"],
	["TUS", "AUB"],
	["OXF", "STK"],
	["AUS", "CST"],
	["NSH", "KNX"],
	["GNV", "ATH"],
	["CMO", "FAY"],
	["QNS", "WAS"],
	["MLN", "SOR"],
	["MIL", "CHI"],
	["WIC", "TUL"],
	["RIC", "RVC"],
	["OLN", "CLH"],
	["SPO", "MRG"],
	["MIS", "GGT"],
	["LV", "REN"],
	["PEO", "NML"],
	["DSM", "CDF"],
	["BGR", "MBO"],
	["ELP", "LCR"],
	["SBO", "FIV"],
	["LAF", "MON"],
	["MOB", "WIR"],
	["HAR", "NFK"],
	["KNT", "AKR"],
	["TOL", "WDC"],
	["MTP", "KAL"],
	["OXO", "HOC"],
	["SBA", "SLO"],
	["IRV", "LBC"],
	["CDC", "STG"],
	["ABI", "STV"],
	["MSL", "BOZ"],
	["MOS", "CHN"],
	["POC", "OGD"],
	["GFK", "FAR"],
	["VER", "BRO"],
	["GB", "ESD"],
	["DET", "ROC"],
	["JAX", "FCO"],
	["HAM", "THI"],
	["CC", "EDI"],
	["MDC", "MGY"],
	["TLR", "DYB"],
	["WLR", "TWD"],
	["LOR", "JAC"],
	["SCO", "LPH"],
	["WBA", "BAL"],
	["DOV", "PRA"],
	["CHS", "WIL"],
	["HEM", "SUF"],
	["WPT", "ANP"],
	["EAS", "BET"],
	["CAM", "NHV"],
	["UCY", "NAS"],
	["MST", "LWS"],
	["CCO", "MAC"],
	["CHT", "JCI"],
	["PMT", "SPB"],
	["ORO", "SCT"],
	["ALB", "VES"],
	// Non-conference rivals, every year.
	["LEX", "LOU", "holiday"],
	["IAC", "AME", "dec"],
	["QCY", "CIN", "dec"],
	["CMO", "CHA", "holiday", "neutral"],
	["PIT", "MOR", "dec"],
	["GNV", "TAL", "nov"],
	["ATH", "ATL", "dec"],
	["CLM", "MDL", "dec"],
	["MIL", "MAD", "dec"],
	["OMA", "LIN", "dec"],
	["SYR", "WAS", "dec"],
	["KIN", "PRV", "dec"],
	["SLC", "LOG", "dec"],
	["ABQ", "LCR", "nov"],
	["NOR", "STW", "dec"],
	["BAY", "HOU", "dec"],
	["DAY", "CIN", "nov"],
	["LDV", "ALB", "dec"],
];

const sidOfBuiltIn = (abbrev: string) => {
	const sid = BUILT_IN_ABBREVS.indexOf(abbrev);
	return sid >= 0 ? sid : undefined;
};

// A School Info file's rivalries: schools by their built-in abbreviation,
// as the rest of the file (schoolInfo.ts).
export const rivalriesFromFile = (
	rows: {
		schools: [string, string];
		name?: string;
		when?: CollegeRivalryWhen;
		neutral?: boolean;
	}[],
) => {
	const out: CollegeRivalry[] = [];
	for (const row of rows) {
		const a = sidOfBuiltIn(row.schools[0]);
		const b = sidOfBuiltIn(row.schools[1]);
		if (a === undefined || b === undefined || a === b) {
			continue;
		}
		const rivalry: CollegeRivalry = { sids: [a, b] };
		if (row.name) {
			rivalry.name = row.name;
		}
		if (row.when) {
			rivalry.when = row.when;
		}
		if (row.neutral) {
			rivalry.neutral = true;
		}
		out.push(rivalry);
	}
	return out;
};

const builtIn = rivalriesFromFile(
	BUILT_IN.map(([a, b, when, neutral]) => ({
		schools: [a, b],
		when,
		neutral: neutral === "neutral",
	})),
);

// This league's rivalries: a School Info file's, else the built-in ones.
export const collegeRivalries = (): CollegeRivalry[] =>
	g.get("collegeRivalries") ?? builtIn;
