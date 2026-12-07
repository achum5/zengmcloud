// A school's home town as a wire story's dateline (recapWire.ts): AP's
// cities that stand alone ("CHICAGO"), any other town with its state the
// Stylebook's way ("DURHAM, N.C.", "AUSTIN, Texas"). New York's boroughs go
// out as NEW YORK.

const STANDALONE = new Set([
	"ATLANTA",
	"BALTIMORE",
	"BOSTON",
	"CHICAGO",
	"CINCINNATI",
	"CLEVELAND",
	"DALLAS",
	"DENVER",
	"DETROIT",
	"HONOLULU",
	"HOUSTON",
	"INDIANAPOLIS",
	"LAS VEGAS",
	"LOS ANGELES",
	"MIAMI",
	"MILWAUKEE",
	"MINNEAPOLIS",
	"NEW ORLEANS",
	"NEW YORK",
	"OKLAHOMA CITY",
	"PHILADELPHIA",
	"PHOENIX",
	"PITTSBURGH",
	"ST. LOUIS",
	"SALT LAKE CITY",
	"SAN ANTONIO",
	"SAN DIEGO",
	"SAN FRANCISCO",
	"SEATTLE",
	"WASHINGTON",
]);

const AP_STATES: Record<string, string> = {
	AL: "Ala.",
	AK: "Alaska",
	AZ: "Ariz.",
	AR: "Ark.",
	CA: "Calif.",
	CO: "Colo.",
	CT: "Conn.",
	DE: "Del.",
	FL: "Fla.",
	GA: "Ga.",
	HI: "Hawaii",
	ID: "Idaho",
	IL: "Ill.",
	IN: "Ind.",
	IA: "Iowa",
	KS: "Kan.",
	KY: "Ky.",
	LA: "La.",
	ME: "Maine",
	MD: "Md.",
	MA: "Mass.",
	MI: "Mich.",
	MN: "Minn.",
	MS: "Miss.",
	MO: "Mo.",
	MT: "Mont.",
	NE: "Neb.",
	NV: "Nev.",
	NH: "N.H.",
	NJ: "N.J.",
	NM: "N.M.",
	NY: "N.Y.",
	NC: "N.C.",
	ND: "N.D.",
	OH: "Ohio",
	OK: "Okla.",
	OR: "Ore.",
	PA: "Pa.",
	RI: "R.I.",
	SC: "S.C.",
	SD: "S.D.",
	TN: "Tenn.",
	TX: "Texas",
	UT: "Utah",
	VT: "Vt.",
	VA: "Va.",
	WA: "Wash.",
	WV: "W.Va.",
	WI: "Wis.",
	WY: "Wyo.",
};

const NEW_YORK = new Set([
	"QUEENS",
	"BRONX",
	"BROOKLYN",
	"MANHATTAN",
	"RIVERDALE",
]);

export const townDateline = (city: string, state: string): string => {
	let town = city.trim().toUpperCase();
	const st = state.trim().toUpperCase();
	if (st === "NY" && NEW_YORK.has(town)) {
		town = "NEW YORK";
	}
	if (st === "DC" || STANDALONE.has(town)) {
		return town;
	}
	const abbrev = AP_STATES[st];
	// (Abroad: the country as it's written, "PARADISE ISLAND, Bahamas".)
	return abbrev
		? `${town}, ${abbrev}`
		: st.length > 2
			? `${town}, ${state.trim()}`
			: town;
};
