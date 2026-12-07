import clsx from "clsx";
import { useMemo } from "react";
import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import { pollRanks } from "../../common/collegeTypes.ts";
import { useLocal } from "../util/local.ts";

// THE TOP 25 RANK BESIDE A SCHOOL'S NAME ("5 Durham"), as college TV and
// sites show it: small and quiet, before the name. A game's sides show the
// rank they took into it (RankTag with the game's rank); everything else the
// school's rank now, in the latest poll (SchoolRank).

// (In a tournament game, its seed in the rank's place, as the tournament's
// broadcasts show it.)
export const RankTag = ({
	className,
	rank,
	seed,
}: {
	className?: string;
	rank: number | undefined;
	seed?: number;
}) =>
	seed !== undefined ? (
		<span className={clsx("school-rank", className)} title="Seed">
			{seed}
		</span>
	) : rank !== undefined ? (
		<span className={clsx("school-rank", className)}>{rank}</span>
	) : null;

// Each ranked school's rank now, by tid.
export const useSchoolRanks = () => {
	const { schoolPolls, season } = useLocal(["schoolPolls", "season"]);
	return useMemo(() => {
		const byTid = new Map<number, number>();
		for (const [sid, rank] of pollRanks(schoolPolls, season)) {
			byTid.set(schoolTid(sid), rank);
		}
		return byTid;
	}, [schoolPolls, season]);
};

// A school's rank now (undefined: unranked, or not a school). (`season`:
// what's shown is from that season - a rank only if it's this one.)
export const useSchoolRank = (
	tid: number | undefined,
	shownSeason?: number,
) => {
	const { schoolPolls, season } = useLocal(["schoolPolls", "season"]);
	return useMemo(
		() =>
			tid !== undefined &&
			isSchoolTid(tid) &&
			(shownSeason === undefined || shownSeason === season)
				? pollRanks(schoolPolls, season).get(sidOfTid(tid))
				: undefined,
		[schoolPolls, season, shownSeason, tid],
	);
};

export const SchoolRank = ({
	className,
	season,
	tid,
}: {
	className?: string;
	season?: number;
	tid: number | undefined;
}) => {
	const rank = useSchoolRank(tid, season);
	return <RankTag className={className} rank={rank} />;
};
