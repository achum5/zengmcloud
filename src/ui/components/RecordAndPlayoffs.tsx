import { helpers } from "../util/helpers.ts";
import { isSchoolTid } from "../../common/college.ts";

export const RecordAndPlayoffs = (
	props: {
		className?: string;
		// A school's season (option "noSeason" has no tid to tell by).
		college?: boolean;
		lost: number;
		noLinks?: boolean;
		roundsWonText?: string;
		season: number;
		tied?: number;
		otl?: number;
		won: number;
	} & (
		| {
				// abbrev and tid are for the link to the roster page for this season
				abbrev: string;
				option?: undefined;
				tid: number;
		  }
		| {
				option: "noSeason";
		  }
	),
) => {
	const { className, lost, noLinks, roundsWonText, season, tied, otl, won } =
		props;

	// A school's season: the college standings and tournament.
	const college =
		props.college || (props.option !== "noSeason" && isSchoolTid(props.tid));

	const seasonText =
		props.option !== "noSeason" ? (
			<span>
				{noLinks ? (
					season
				) : (
					<a
						href={helpers.leagueUrl([
							"roster",
							`${props.abbrev}_${props.tid}`,
							season,
						])}
					>
						{season}
					</a>
				)}
				:{" "}
			</span>
		) : null;

	const record = helpers.formatRecord({
		won,
		lost,
		otl,
		tied,
	});

	const recordText = noLinks ? (
		record
	) : (
		<a
			href={helpers.leagueUrl(
				college ? ["standings", season, "college"] : ["standings", season],
			)}
		>
			{record}
		</a>
	);
	const extraText =
		roundsWonText !== undefined && roundsWonText !== "" ? (
			<span>
				,{" "}
				{noLinks ? (
					roundsWonText
				) : (
					<a
						href={helpers.leagueUrl(
							college ? ["playoffs", season, "college"] : ["playoffs", season],
						)}
					>
						{roundsWonText}
					</a>
				)}
			</span>
		) : null;
	return (
		<span className={className}>
			{seasonText}
			{recordText}
			{extraText}
		</span>
	);
};
