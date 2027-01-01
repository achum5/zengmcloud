import { makeCourtRng } from "../courtRng.ts";
import type { CourtsideRows } from "./courtsideLayout.ts";
import type { ArenaTeam } from "./arena.ts";
import { lightness, rgbOf, shade } from "./colors.ts";
import { barnDeckFor, collegeBuilding, isHomeOf } from "./bowlData.ts";
import type { BoardStyle, BuildingBoard } from "./gpu/scoreboard.ts";
import { JUMBO_STYLES, type JumboStyle } from "./jumbotron.ts";

// THE BUILDING ROUND THE FLOOR, AS DATA. What one arena does differently
// from another - its seats and who is in them, their colors, its boards - is
// read off one of these by whatever draws it (see arena.ts). It is made from
// the home team (arenaSpecFor), the same every game in that building; one
// day an arena editor hands one over instead.

export type ArenaSpec = {
	// The seats on the floor (see paintCourtside): rows of padded chairs
	// behind each baseline, the back row up a step, in the far corners
	// past the benches, and all along the near sideline.
	courtside: CourtsideRows & {
		chair: string;
		// Of the people in them, how many wear the home team's colors (the
		// rest dressed for a night out), and how many of those a jersey.
		homeShare: number;
		jerseyShare: number;
	};
	// The stands: the seats' color; how many of the home fans down low hold
	// up a sign (the D and the fence); a tunnel in under the lower deck at
	// every how many aisles (none, 0).
	stands: {
		seat: string;
		signShare: number;
		tunnelEvery: number;
		// The stripes along the box fronts (a building's own that has them):
		// left out, the home team's color.
		trim?: string;
		// A building's second seat color, where some sections have their own
		// (Chaifetz's black chairs at center court - bowl.py DARK_X).
		seatDark?: string;
		// Its third (Miami's: a pattern of gold ones all round its red seats -
		// bowl.py's "third").
		seatThird?: string;
		// Its upper deck's, where that isn't the lower bowl's (Toronto's: slate
		// blue over burgundy - bowl.py's "upper").
		seatUpper?: string;
		// Two more of a building whose seats are of many colors, mixed (New
		// Orleans's - bowl.py's "fourth" and "fifth", in its shells).
		seatFourth?: string;
		seatFifth?: string;
		// Its seats' shells, where they aren't the color of what is sat on
		// (Cleveland's: wine cushions in black shells).
		seatShell?: string;
		// Its benches' color, where it has benches (bowl.py kind 4): left
		// out, the seats'.
		bench?: string;
	};
	// How dark the bowl is round the lit floor, the upper deck darkest (1 as
	// it is, 0 lit right up).
	lighting: {
		bowl: number;
	};
	// The lit panels on the baskets' bases: what they say.
	stanchion: {
		panel: string;
	};
	// The officials' shirts: NBA gray with black sleeves and sides, or the
	// old black and white stripes.
	officials: "gray" | "stripes";
	// Behind each bench: its drinks coolers (their color), a stack of
	// cups on each; and the pile of towels by the scorer's table.
	bench: {
		cooler: string;
		towels: string;
	};
	// At a timeout: the dance team (how many of them - up to seven - and of
	// the timeouts, how many they come out for).
	entertainment: {
		dancers: number;
		danceShare: number;
	};
	// The board over center court: its shape (see jumbotron.ts) - and, built
	// in Blender (see gpu/scoreboard.ts), the one of its kind it is: a cube
	// or a tower of screens, a halo or an oval right round, a wide one.
	jumbotron: {
		style: JumboStyle;
		board: BoardStyle | BuildingBoard;
	};
};

const DEFAULT_MAIN = "#8c1d40";

// San Antonio's: black seats all through.
const SAN_ANTONIO: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1b1c1f",
		seatDark: "#1b1c1f",
		trim: "#c4ced4",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "ring" },
};

// Oklahoma City's: black seats all through.
const OKLAHOMA_CITY: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181c",
		seatDark: "#17181c",
		trim: "#007ac1",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "ring" },
};

// Indiana's: near-black seats all through.
const INDIANA: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1b1c1f",
		seatDark: "#1b1c1f",
		trim: "#002d62",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Atlanta's: black seats all through, gray leather ones up in the clubs.
const ATLANTA: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181b",
		seatDark: "#1b1c1f",
		seatThird: "#77756f",
		trim: "#26282d",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Orlando's: royal blue seats, near black ones in the club corners and boxes.
const ORLANDO: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1f3f97",
		seatThird: "#33363e",
		trim: "#2f78b8",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Utah's: near-black seats all through, a little navy in the lower stands.
const UTAH: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#15171e",
		seatDark: "#15161a",
		seatUpper: "#151619",
		seatThird: "#141518",
		seatShell: "#101114",
		trim: "#2b2140",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "wide" },
};

// Sacramento's: every seat black.
const SACRAMENTO: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181c",
		seatDark: "#141518",
		trim: "#5a2d81",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// New Orleans's: blue seats in navy shells, pale green and grey ones mixed in
// round the corners and the ends, tan and grey ones up top, tan in the suites.
const NEW_ORLEANS: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#203c7a",
		seatDark: "#1a1b1e",
		seatUpper: "#5e5241",
		seatThird: "#524d46",
		seatFourth: "#454447",
		seatFifth: "#5f6a60",
		seatShell: "#142150",
		trim: "#2a4690",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Memphis's: every seat a charcoal just off navy.
const MEMPHIS: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#23262f",
		seatThird: "#2b2e37",
		trim: "#5d76a9",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Portland's: charcoal seats down low, black ones along the club, red ones
// everywhere else.
const PORTLAND: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#2c2d30",
		seatDark: "#1a1b1e",
		seatUpper: "#66121f",
		seatThird: "#1a1a1c",
		trim: "#b01e2e",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Washington's: black seats all through.
const WASHINGTON: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1b1c20",
		trim: "#1f4f86",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Brooklyn's: black seats all through.
const BROOKLYN: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181a",
		seatDark: "#17181a",
		trim: "#1b1c1f",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Minnesota's: darkest blue-grey seats all through.
const MINNESOTA: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1f242e",
		seatDark: "#1b1f27",
		trim: "#27508c",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Detroit's: black seats all through, red walls behind them.
const DETROIT: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1a1b1e",
		seatDark: "#1a1b1e",
		trim: "#1d428a",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

const NEW_YORK: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1b2230",
		seatDark: "#15181f",
		trim: "#1d428a",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Charlotte's (as rebuilt for 2025-26): black seats all through, the wall
// over its open end in blue.
const CHARLOTTE: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#191a1e",
		seatDark: "#191a1e",
		trim: "#3d8397",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "wide" },
};

// Milwaukee's: black seats all through, floor chairs too.
const MILWAUKEE: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181b",
		seatDark: "#17181b",
		trim: "#00471b",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Houston's: black seats all through, dark gray chairs on the floor.
const HOUSTON: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181b",
		seatDark: "#24262b",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Phoenix's: black seats all through, purple in its steel.
const PHOENIX: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#17181b",
		seatDark: "#17181b",
		trim: "#251a4a",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
};

// Los Angeles's: purple seats in the second deck's sides and up top, black
// ones in all the rest, its walls in the color of whoever is home.
const losAngeles = (
	trim?: string,
): Partial<Pick<ArenaSpec, "stands" | "jumbotron">> => ({
	stands: {
		seat: "#2b2152",
		seatDark: "#17181b",
		...(trim ? { trim } : {}),
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
});

// The Clippers' own: near black all through.
const CLIPPERS: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#16171a",
		seatUpper: "#16171a",
		seatThird: "#1b1b1d",
		seatShell: "#0e0f11",
		trim: "#1a1b1e",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
};

// Golden State's: navy seats near black all through, black chairs on the
// floor, the ways out to it blue (its board is the building's own).
const GOLDEN_STATE: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1b2030",
		seatDark: "#17181b",
		trim: "#1d3f8f",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "halo" },
};

// Philadelphia's: black seats all through since 2020 (its board is the
// building's own).
const PHILADELPHIA: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1c1d20",
		seatDark: "#17181b",
		trim: "#1d4fa0",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "wide" },
};

// Denver's: black seats all through, floor chairs too (its board is the
// building's own).
const DENVER: Partial<Pick<ArenaSpec, "stands" | "jumbotron">> = {
	stands: {
		seat: "#1a1b1e",
		seatDark: "#141518",
		trim: "#1d3a6b",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "wide" },
};

// Chicago Stadium's: red seats all over, dark red where they are higher up.
const STADIUM_SPEC = {
	stands: {
		seat: "#6e2023",
		seatUpper: "#641f22",
		seatThird: "#6e2023",
		trim: "#6b2a29",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "garden" },
} as const;
// The Forum's: gold seats on the far side, orange ones on the near, white covers
// on the chairs along the floor.
const FORUM_SPEC = {
	stands: {
		seat: "#c9b45c",
		seatUpper: "#c9b45c",
		// (Orange, as deep as shows it next to the gold: see bowlGl.ts seatSeen.)
		seatThird: "#863d00",
		seatFourth: "#863d00",
		seatFifth: "#d9d9de",
		trim: "#8a4a2b",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "garden" },
} as const;
// The Spectrum's: maroon seats, all three levels.
const SPECTRUM_SPEC = {
	stands: {
		seat: "#651a22",
		seatUpper: "#5c1820",
		seatThird: "#651a22",
		trim: "#9c2a2c",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "garden" },
} as const;
// The Oakland Coliseum Arena's: blue seats below, green above, brown chairs on
// the floor.
const OAKLAND_SPEC = {
	stands: {
		seat: "#2a2e80",
		seatUpper: "#1b5237",
		seatThird: "#54433c",
		trim: "#244f9c",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "garden" },
} as const;
// (Rebuilt: navy ones all through, black chairs on the floor.)
const ORACLE_SPEC = {
	stands: {
		seat: "#1d2740",
		seatDark: "#17181b",
		trim: "#1f3a6e",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// The Palace of Auburn Hills's: plum seats, red chairs in the suites, black ones
// on the floor; from its last board on the pulled-out ones black too, then all
// of them up to the suites.
const PALACE_STANDS = {
	seat: "#594057",
	seatDark: "#17181b",
	seatThird: "#594057",
	seatUpper: "#594057",
	seatFourth: "#a3261c",
	trim: "#1f3d8c",
	signShare: 0.03,
	tunnelEvery: 2,
} as const;
const PALACE_SPEC = {
	stands: PALACE_STANDS,
	jumbotron: { style: "halo", board: "ring" },
} as const;
const PALACE_15 = {
	...PALACE_SPEC,
	stands: { ...PALACE_STANDS, seatThird: "#1c1d20" },
} as const;
const PALACE_16 = {
	...PALACE_SPEC,
	stands: { ...PALACE_15.stands, seat: "#1c1d20" },
} as const;
// Arco Arena's: the rows by the floor red, blue behind them and upstairs, red
// chairs in the boxes at the upper level's front; the pulled-out rows a greyer
// blue, later black ones and red.
const ARCO_STANDS = {
	seat: "#6b1f22",
	seatDark: "#17181b",
	seatThird: "#2c4068",
	seatUpper: "#24408f",
	seatFourth: "#2c4068",
	seatFifth: "#8f2418",
	trim: "#7a1a1e",
	signShare: 0.03,
	tunnelEvery: 2,
} as const;
const ARCO_OLD = {
	stands: ARCO_STANDS,
	jumbotron: { style: "halo", board: "ring" },
} as const;
const ARCO_LATE = {
	...ARCO_OLD,
	stands: { ...ARCO_STANDS, seatThird: "#1c1d20", seatFourth: "#6b1f22" },
} as const;
// KeyArena's: red chairs with black shells, green ones on the floor; the
// Coliseum's before it: red, the last rows of the lower stand pale, dark red
// upstairs.
const KEYARENA = {
	stands: {
		seat: "#701c21",
		seatDark: "#201c1d",
		seatThird: "#1d443b",
		seatUpper: "#701c21",
		trim: "#1b463a",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const SEATTLE_COLISEUM = {
	stands: {
		seat: "#8a2a1c",
		seatDark: "#201c1d",
		seatThird: "#8a2a1c",
		seatUpper: "#5a1c1c",
		seatFourth: "#b39a5c",
		trim: "#8a2a1c",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// Memorial Coliseum's: blue below, dark red above, chairs on the floor.
const MEMORIAL = {
	stands: {
		seat: "#17306f",
		seatDark: "#201c1d",
		seatThird: "#17306f",
		seatUpper: "#5f111b",
		seatFourth: "#36497a",
		trim: "#23467f",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// Reunion Arena: blue seats with a green row every few, dark green ones later.
const REUNION = {
	stands: {
		seat: "#102f92",
		seatDark: "#102f92",
		seatThird: "#053a1d",
		seatUpper: "#102f92",
		seatFourth: "#053a1d",
		trim: "#27519c",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const REUNION_GREEN = {
	...REUNION,
	stands: {
		...REUNION.stands,
		seat: "#12332f",
		seatDark: "#12332f",
		seatThird: "#12332f",
		seatUpper: "#12332f",
		seatFourth: "#12332f",
		trim: "#24413d",
	},
} as const;
// Market Square Arena: red-orange seats, navy ones later; brown chairs on the
// floor.
const MARKET = {
	stands: {
		seat: "#7d2c00",
		seatShell: "#742300",
		seatDark: "#7d2c00",
		seatThird: "#7d2c00",
		seatUpper: "#7d2c00",
		seatFourth: "#4d3626",
		trim: "#b9b4a6",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const MARKET_NAVY = {
	...MARKET,
	stands: {
		...MARKET.stands,
		seat: "#151d3a",
		seatShell: "#151d3a",
		seatDark: "#151d3a",
		seatThird: "#151d3a",
		seatUpper: "#151d3a",
		trim: "#2a3150",
	},
} as const;
// The Summit: orange, red, gold and plum seats, one here and one there; navy ones
// from its last renovation on.
const SUMMIT = {
	stands: {
		seat: "#a02c00",
		seatShell: "#a02c00",
		seatDark: "#a02c00",
		seatThird: "#8c0600",
		seatUpper: "#a86800",
		seatFourth: "#4a0c34",
		seatFifth: "#6a0a08",
		trim: "#2c55ab",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// The Miami Arena: a deep blue green all through.
const MIAMI_ARENA = {
	stands: {
		seat: "#10443f",
		seatShell: "#10443f",
		seatDark: "#10443f",
		seatUpper: "#10443f",
		trim: "#10443f",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// The Charlotte Coliseum: teal ones all through.
const CHARLOTTE_COLISEUM = {
	stands: {
		seat: "#16786f",
		seatShell: "#16786f",
		seatDark: "#16786f",
		seatUpper: "#16786f",
		trim: "#16786f",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
// McNichols Arena: orange ones, gold ones behind them, dark ones upstairs; burgundy for
// the orange by its last years, along the top of the table's side too.
const MCNICHOLS = {
	stands: {
		seat: "#ff7c10",
		seatShell: "#ff7c10",
		seatDark: "#ff7c10",
		seatThird: "#d88f00",
		seatUpper: "#23242c",
		seatFourth: "#ff7c10",
		seatFifth: "#23242c",
		trim: "#8c2a1e",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const MCNICHOLS87 = {
	...MCNICHOLS,
	stands: { ...MCNICHOLS.stands, seatFourth: "#2a2b31" },
} as const;
const MCNICHOLS96 = {
	...MCNICHOLS,
	stands: {
		...MCNICHOLS.stands,
		seat: "#6a0a26",
		seatShell: "#6a0a26",
		seatDark: "#6a0a26",
		seatFourth: "#2a2b31",
		seatFifth: "#6a0a26",
	},
} as const;
// HemisFair Arena, San Antonio: dark red ones round the floor, dull blue ones behind
// them, pale ones along the top; orange at the ends once it had its upper level.
// The Salt Palace: blue ones all round, red ones behind them, plum chairs on the floor.
const SALT_PALACE = {
	stands: {
		seat: "#22479c",
		seatShell: "#22479c",
		seatDark: "#26282d",
		seatThird: "#633650",
		seatUpper: "#8c2f1e",
		trim: "#d9cfb8",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const HEMISFAIR = {
	stands: {
		seat: "#7c2226",
		seatShell: "#7c2226",
		seatDark: "#26282d",
		seatThird: "#b5a983",
		seatUpper: "#454f68",
		seatFourth: "#94927a",
		seatFifth: "#ff7c10",
		trim: "#8a8371",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "halo", board: "ring" },
} as const;
const COMPAQ = {
	...SUMMIT,
	stands: {
		...SUMMIT.stands,
		seat: "#131c36",
		seatShell: "#131c36",
		seatDark: "#131c36",
		seatThird: "#131c36",
		seatUpper: "#131c36",
		seatFourth: "#131c36",
		seatFifth: "#17181d",
	},
} as const;
// The Milwaukee Arena, the MECCA: tan and gold ones of plywood, red-brown pull-out
// ones by the floor.
const MECCA = {
	stands: {
		seat: "#70511f",
		seatShell: "#70511f",
		seatDark: "#5f441b",
		seatThird: "#67572a",
		seatUpper: "#61461c",
		seatFourth: "#7a4517",
		trim: "#2b5cab",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
} as const;
// The Coliseum at Richfield: orange and rust-brown ones, two and two along a row.
// (Given lighter than they are: a light seat keeps its color, see bowlGl.ts LIGHT_SEAT.)
const RICHFIELD = {
	stands: {
		seat: "#ff8a14",
		seatShell: "#ff8a14",
		seatDark: "#f07f10",
		seatThird: "#84300f",
		seatUpper: "#ff8a14",
		seatFourth: "#5a3a28",
		trim: "#8c8272",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
} as const;
// The Capital Centre: navy below, red above.
const CAPITAL_CENTRE = {
	stands: {
		seat: "#1b3678",
		seatShell: "#1b3678",
		seatDark: "#1b3678",
		seatThird: "#1b3678",
		seatUpper: "#c02a1c",
		seatFourth: "#5a3a28",
		trim: "#8f8a80",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
} as const;
// Arizona Veterans Memorial Coliseum: orange-red, the rows by the floor and the stands
// behind the baskets gold, black folding chairs under the ends' walls.
const SUNS_COLISEUM = {
	stands: {
		seat: "#a83c23",
		seatShell: "#a83c23",
		seatDark: "#26282d",
		seatThird: "#d8a63e",
		seatUpper: "#a83c23",
		trim: "#d8d3c6",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
} as const;
// The Omni: orange-red, gold and plum ones as they came, red folding chairs by the floor.
// (Given lighter than they are: a light seat keeps its color, see bowlGl.ts LIGHT_SEAT.)
const OMNI = {
	stands: {
		seat: "#ff7414",
		seatShell: "#ff7414",
		seatDark: "#1d1e21",
		seatThird: "#ffae35",
		seatFourth: "#8a1838",
		seatFifth: "#c01818",
		seatUpper: "#ff6e12",
		trim: "#a81f28",
		signShare: 0.03,
		tunnelEvery: 2,
	},
	jumbotron: { style: "cube", board: "cube" },
} as const;
const MILWAUKEE_ARENA = {
	...MECCA,
	stands: { ...MECCA.stands, trim: "#c9c1ac" },
} as const;
// The real buildings' own (see bowlData.ts ARENA_BOWLS): what their seats
// and boards are, by the team that plays there (with the building too, for
// one of a team's that isn't its newest).
const REAL: Record<string, Partial<Pick<ArenaSpec, "stands" | "jumbotron">>> = {
	// TD Garden: all-black seats since 2019; the four-sided board over
	// center court, the building's name on it.
	"BOS|Boston": {
		stands: { seat: "#17181b", signShare: 0.03, tunnelEvery: 2 },
		jumbotron: { style: "cube", board: "garden" },
	},
	// Chicago Stadium's, red all over.
	"CHS|Chicago|chicagoStadium47": STADIUM_SPEC,
	"CHI|Chicago|chicagoStadium47": STADIUM_SPEC,
	"CHI|Chicago|chicagoStadium76": STADIUM_SPEC,
	"CHI|Chicago|chicagoStadium": STADIUM_SPEC,
	// The Forum's.
	"LAL|Los Angeles|forum68": FORUM_SPEC,
	"LA|Los Angeles|forum68": FORUM_SPEC,
	"LAE|Los Angeles|forum68": FORUM_SPEC,
	"LAL|Los Angeles|forum85": FORUM_SPEC,
	"LA|Los Angeles|forum85": FORUM_SPEC,
	"LAE|Los Angeles|forum85": FORUM_SPEC,
	"LAL|Los Angeles|forum": FORUM_SPEC,
	"LA|Los Angeles|forum": FORUM_SPEC,
	"LAE|Los Angeles|forum": FORUM_SPEC,
	// The Spectrum's.
	"PHI|Philadelphia|spectrum68": SPECTRUM_SPEC,
	"PHI|Philadelphia|spectrum73": SPECTRUM_SPEC,
	"PHI|Philadelphia|spectrum83": SPECTRUM_SPEC,
	"PHI|Philadelphia|spectrum": SPECTRUM_SPEC,
	// Boston Garden's: wooden ones till 1969 (see bowlData.ts: a guess), red all
	// over after it, its lower ones gold in the end.
	"BOS|Boston|bostonGarden47": {
		stands: {
			seat: "#402e21",
			trim: "#8d8b85",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "garden" },
	},
	"BOS|Boston|bostonGarden": {
		stands: {
			seat: "#7c1f26",
			trim: "#a02530",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "garden" },
	},
	"BOS|Boston|bostonGarden84": {
		stands: {
			seat: "#c79a3c",
			seatUpper: "#7c1f26",
			seatThird: "#7c1f26",
			trim: "#a02530",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "garden" },
	},
	// Cleveland's (as rebuilt in 2019): wine seats in black shells, black
	// chairs on the floor and in the suites, its walls' wine (its board is the
	// building's own: see bowlData.ts).
	"CLE|Cleveland": {
		stands: {
			seat: "#5e0c1f",
			seatDark: "#1b1c1f",
			seatShell: "#1b1c1f",
			trim: "#861c2e",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "wide" },
	},
	"CHA|Charlotte": CHARLOTTE,
	"CHQ|Charlotte": CHARLOTTE,
	"CHH|Charlotte": CHARLOTTE,
	// Miami's: red seats, black ones by the floor, flames of gold ones among
	// them; its walls red.
	"MIA|Miami": {
		stands: {
			seat: "#a81218",
			seatDark: "#1a191b",
			seatThird: "#c4610f",
			trim: "#7d1118",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "halo", board: "ring" },
	},
	// Dallas's: black seats all through.
	"DAL|Dallas": {
		stands: {
			seat: "#1c1d20",
			seatDark: "#1c1d20",
			trim: "#1c2a5e",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "ring" },
	},
	// Toronto's: black seats low down, gold over them, burgundy behind those,
	// slate blue up top, all in black shells.
	"TOR|Toronto": {
		stands: {
			seat: "#6a1c29",
			seatDark: "#1a1b1e",
			seatThird: "#b5823c",
			seatUpper: "#3a4c5a",
			seatShell: "#1b1c1f",
			trim: "#1b2a54",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "cube", board: "ring" },
	},
	"PHX|Phoenix": PHOENIX,
	"PHO|Phoenix": PHOENIX,
	"SAS|San Antonio": SAN_ANTONIO,
	"SA|San Antonio": SAN_ANTONIO,
	"MIL|Milwaukee": MILWAUKEE,
	"OKC|Oklahoma City": OKLAHOMA_CITY,
	"MIN|Minnesota": MINNESOTA,
	"ATL|Atlanta": ATLANTA,
	"ORL|Orlando": ORLANDO,
	"MEM|Memphis": MEMPHIS,
	"MIN|Minneapolis": MINNESOTA,
	"NOK|New Orleans/Oklahoma City": OKLAHOMA_CITY,
	"SAC|Sacramento": SACRAMENTO,
	"MIL|Milwaukee|milwaukeeArena": MILWAUKEE_ARENA,
	"MIL|Milwaukee|mecca": MECCA,
	"CLE|Cleveland|richfield": RICHFIELD,
	"CLE|Cleveland|richfield86": RICHFIELD,
	"ATL|Atlanta|omni": OMNI,
	"ATL|Atlanta|omni85": OMNI,
	"ATL|Atlanta|omni96": OMNI,
	"PHO|Phoenix|sunsColiseum": SUNS_COLISEUM,
	"PHO|Phoenix|sunsColiseum82": SUNS_COLISEUM,
	"PHO|Phoenix|phoenixColiseum": SUNS_COLISEUM,
	"PHX|Phoenix|sunsColiseum": SUNS_COLISEUM,
	"PHX|Phoenix|sunsColiseum82": SUNS_COLISEUM,
	"PHX|Phoenix|phoenixColiseum": SUNS_COLISEUM,
	"UTA|Utah|saltPalace": SALT_PALACE,
	"MIA|Miami|miamiArena": MIAMI_ARENA,
	"SAS|San Antonio|hemisfair": HEMISFAIR,
	"SAS|San Antonio|hemisfair79": HEMISFAIR,
	"SAS|San Antonio|hemisfair87": HEMISFAIR,
	"CHA|Charlotte|charlotteColiseum": CHARLOTTE_COLISEUM,
	"CHQ|Charlotte|charlotteColiseum": CHARLOTTE_COLISEUM,
	"CHH|Charlotte|charlotteColiseum": CHARLOTTE_COLISEUM,
	"DEN|Denver|mcnichols": MCNICHOLS,
	"DNN|Denver|mcnichols": MCNICHOLS,
	"DEN|Denver|mcnichols87": MCNICHOLS87,
	"DNN|Denver|mcnichols87": MCNICHOLS87,
	"DEN|Denver|mcnichols96": MCNICHOLS96,
	"DNN|Denver|mcnichols96": MCNICHOLS96,
	"HOU|Houston|summit": SUMMIT,
	"HOU|Houston|summit87": SUMMIT,
	"HOU|Houston|compaq99": COMPAQ,
	"IND|Indiana|marketSquare": MARKET,
	"IND|Indiana|marketSquare85": MARKET,
	"IND|Indiana|marketSquare96": MARKET_NAVY,
	"DAL|Dallas|reunion": REUNION,
	"DAL|Dallas|reunion92": REUNION,
	"DAL|Dallas|reunion94": REUNION_GREEN,
	"POR|Portland|memorialColiseum": MEMORIAL,
	"POR|Portland|memorialColiseum90": MEMORIAL,
	"SEA|Seattle|keyArena": KEYARENA,
	"SEA|Seattle|keyArena96": KEYARENA,
	"SEA|Seattle|seattleColiseum": SEATTLE_COLISEUM,
	"SEA|Seattle|seattleColiseum86": SEATTLE_COLISEUM,
	"SAC|Sacramento|arco89": ARCO_OLD,
	"SAC|Sacramento|arco92": ARCO_OLD,
	"SAC|Sacramento|arco": ARCO_LATE,
	"NOP|New Orleans": NEW_ORLEANS,
	"NOL|New Orleans": NEW_ORLEANS,
	"NOH|New Orleans": NEW_ORLEANS,
	"UTA|Utah": UTAH,
	"POR|Portland": PORTLAND,
	"HOU|Houston": HOUSTON,
	"IND|Indiana": INDIANA,
	"DET|Detroit": DETROIT,
	"DET|Detroit|palace89": PALACE_SPEC,
	"DET|Detroit|palace00": PALACE_SPEC,
	"DET|Detroit|palace": PALACE_SPEC,
	"DET|Detroit|palace15": PALACE_15,
	"DET|Detroit|palace16": PALACE_16,
	"WAS|Washington": WASHINGTON,
	"WSB|Washington": WASHINGTON,
	"CAP|Capital|capitalCentre": CAPITAL_CENTRE,
	"WSB|Washington|capitalCentre": CAPITAL_CENTRE,
	"WAS|Washington|capitalCentre": CAPITAL_CENTRE,
	"BKN|Brooklyn": BROOKLYN,
	"BRK|Brooklyn": BROOKLYN,
	// New York's: seats of the darkest blue all through.
	"NYK|New York": NEW_YORK,
	"NYC|New York": NEW_YORK,
	"LAL|Los Angeles": losAngeles("#c98a1e"),
	"LAC|Los Angeles": CLIPPERS,
	"LAC|Los Angeles|losangeles": losAngeles("#a5152a"),
	"LA|Los Angeles": losAngeles(),
	"LAE|Los Angeles": losAngeles(),
	"GSW|Golden State": GOLDEN_STATE,
	"GS|Golden State": GOLDEN_STATE,
	"GSW|Golden State|oaklandColiseum": OAKLAND_SPEC,
	"GS|Golden State|oaklandColiseum": OAKLAND_SPEC,
	"GSW|Golden State|oaklandColiseum94": OAKLAND_SPEC,
	"GS|Golden State|oaklandColiseum94": OAKLAND_SPEC,
	"GSW|Golden State|oracleArena98": ORACLE_SPEC,
	"GS|Golden State|oracleArena98": ORACLE_SPEC,
	"GSW|Golden State|oracleArena": ORACLE_SPEC,
	"GS|Golden State|oracleArena": ORACLE_SPEC,
	"SF|San Francisco": GOLDEN_STATE,
	"PHI|Philadelphia": PHILADELPHIA,
	// Chicago's: dark red seats in black shells, black chairs on the floor and
	// in the suites, red along the top of its low wall.
	"CHI|Chicago": {
		stands: {
			seat: "#6b121b",
			seatDark: "#17181b",
			seatShell: "#1b1c1f",
			trim: "#b3101f",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		jumbotron: { style: "halo", board: "ring" },
	},
	"DEN|Denver": DENVER,
	"DNN|Denver": DENVER,
};

// A school in a college building's neutral copy (see bowlData.ts
// COLLEGE_BOWLS): its seats as baked (arenas.py NEUTRAL_SEAT), grey stripes,
// black chairs on the floor - no school's colors. (Its sections with their
// own color, where it has them, black.) In its own building, School Info's
// (SchoolArena), its seats and stripes in the colors the file gives them.
const SCHOOL_NEUTRAL = {
	seat: "#3d4048",
	seatDark: "#16171b",
	trim: "#4a4e56",
	chair: "#16171b",
};

// The color a team's seats are a shade of: its first that is one - whites and
// silvers left over, that a stand of seats would be a sheet of white in -
// or none.
const PALE = 0.6;
const seatsOf = (colors: readonly string[] | undefined) =>
	(colors?.length ? colors : [DEFAULT_MAIN]).find((c) => {
		const rgb = rgbOf(c);
		return lightness(c) < PALE || Math.max(...rgb) - Math.min(...rgb) > 90;
	});

// (Decided by the building - the same seats every game in it.)
export const arenaSpecFor = (
	home: ArenaTeam | undefined,
	// The building it is that season (see bowlData.ts arenaBowlKey), where it's
	// known: in one that isn't its own, not its own building's seats.
	building?: string,
): ArenaSpec => {
	const r = makeCourtRng(`arena|${home?.abbrev ?? home?.name ?? ""}`);
	const main = home?.colors?.[0] || DEFAULT_MAIN;
	const seats = seatsOf(home?.colors);
	const deck = barnDeckFor(building);
	const spec: ArenaSpec = {
		courtside: {
			...(deck ? { deck } : {}),
			endRows: 2,
			cornerRows: 2,
			nearRows: 2,
			chair: r() < 0.5 ? "#16171b" : shade(main, -0.38),
			homeShare: 0.25,
			jerseyShare: 0.35,
		},
		stands: {
			seat: r() < 0.55 && seats ? shade(seats, -0.28) : "#4b505b",
			signShare: 0.03,
			tunnelEvery: 2,
		},
		lighting: {
			bowl: 1,
		},
		stanchion: {
			panel: (home?.name || "Home").toUpperCase(),
		},
		officials: "gray",
		bench: {
			cooler: r() < 0.7 ? "#f07c1c" : "#3d9a46",
			towels: "#f4f4f2",
		},
		entertainment: {
			dancers: 7,
			danceShare: 0.6,
		},
		jumbotron: boardOf(
			JUMBO_STYLES[Math.floor(r() * JUMBO_STYLES.length)]!,
			r(),
		),
		...(home?.sid === undefined &&
		(building === undefined || isHomeOf(building, home))
			? (REAL[`${home?.abbrev}|${home?.region}|${building}`] ??
				REAL[`${home?.abbrev}|${home?.region}`])
			: undefined),
	};
	// A neutral floor's (see neutralSite.ts): grey seats, black chairs on
	// the floor and few in either team's colors there, no dance team - the
	// tournament's name on the baskets.
	const seatShell = building && collegeBuilding(building)?.seatShell;
	const shell = seatShell ? { seatShell } : {};
	if (home?.neutral) {
		spec.courtside.chair = SCHOOL_NEUTRAL.chair;
		spec.courtside.homeShare = 0.12;
		spec.stands = {
			...spec.stands,
			seat: SCHOOL_NEUTRAL.seat,
			seatDark: SCHOOL_NEUTRAL.seatDark,
			trim: SCHOOL_NEUTRAL.trim,
			...shell,
		};
		spec.entertainment = { dancers: 0, danceShare: 0 };
		return spec;
	}
	if (home?.sid !== undefined) {
		const own = home.own;
		// The built-in Minnesota home uses the second chair color for
		// the midcourt blocks. School Info and neutral sites keep their paint.
		const garden = !own && building === "newyork" && home.abbrev === "QNS";
		if (garden) spec.jumbotron = { style: "cube", board: "drum" };
		const capital = !own && building === "washington" && home.abbrev === "WAS";
		if (capital) spec.jumbotron = { style: "cube", board: "tiers" };
		const forum = !own && building === "memphis" && home.abbrev === "MEM";
		if (forum) spec.jumbotron = { style: "cube", board: "cushion" };
		const fiserv = !own && building === "milwaukee" && home.abbrev === "MIL";
		const barn = !own && building === "barn" && home.abbrev === "MIN";
		if (fiserv) spec.jumbotron = { style: "cube", board: "flare" };
		spec.courtside.chair = SCHOOL_NEUTRAL.chair;
		spec.stands = {
			...spec.stands,
			seat: own?.seat ?? (garden ? "#1b2230" : capital ? "#1b1c20" : forum ? "#23262f" : fiserv ? "#17181b" : barn ? "#7a0019" : SCHOOL_NEUTRAL.seat),
			seatDark: own?.seatDark ?? (garden ? "#15181f" : capital ? "#1b1c20" : forum ? "#23262f" : fiserv ? "#17181b" : barn ? "#ffcc33" : SCHOOL_NEUTRAL.seatDark),
			...(own?.seatThird ? { seatThird: own.seatThird } : {}),
			...(own?.bench ? { bench: own.bench } : {}),
			// (Its own building's: the file's, or the school's color.)
			trim: own ? own.trim : barn ? "#7a0019" : SCHOOL_NEUTRAL.trim,
			...shell,
		};
	}
	return spec;
};

const boardOf = (style: JumboStyle, k: number): ArenaSpec["jumbotron"] => ({
	style,
	board:
		style === "cube"
			? k < 0.6
				? "cube"
				: "tower"
			: style === "halo"
				? k < 0.5
					? "halo"
					: "ring"
				: "wide",
});
