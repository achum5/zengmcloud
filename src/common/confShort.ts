// A conference as people say it: "the East" for the Eastern Conference, and
// any other by its own name.
export const confShort = (name: string): string => {
	const m = /^(east|west|north|south)(?:ern)?(?: conference)?$/i.exec(
		name.trim(),
	);
	return m
		? `the ${m[1]![0]!.toUpperCase()}${m[1]!.slice(1).toLowerCase()}`
		: `the ${name.trim().replace(/^the /i, "")}`;
};
