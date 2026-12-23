import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLeagueWord } from "../hooks/useLeagueWord.ts";
import { useLeagueTitleLogo } from "../components/LeagueLogo.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import {
	CountBadge,
	wrappedPlayerNameLabels,
} from "../components/PlayerNameLabels.tsx";
import { LogoLink } from "../components/LogoLink.tsx";
import { local, useLocal } from "../util/local.ts";
import { displaySeed, schoolTid } from "../../common/college.ts";

// The college level: national champions and awards.
const COLLEGE_TYPE = [{ key: "college", label: "College" }];
import { wrappedLink } from "../components/wrappedLink.tsx";

const awardName = (
	award: {
		pid: number;
		pos: string | undefined;
		name: string;
		tid: number;
		abbrev: string;
		count: number;
	},
	season: number,
	userTid: number,
) => {
	const wrappedValue = wrappedPlayerNameLabels({
		pid: award.pid,
		pos: award.pos,
		season,
		legacyName: award.name,
		abbrev: award.abbrev,
		tid: award.tid,
		count: award.count,
	});

	// This is our team.
	if (award.tid === userTid) {
		return {
			...wrappedValue,
			classNames: "table-info",
		};
	}

	return wrappedValue;
};

const teamName = (
	t: View<"historyAll">["seasons"][number]["champ"],
	season: number,
) => {
	if (t) {
		const seed =
			t.seed !== undefined
				? `${displaySeed(t.seed, local.getState().college)}. `
				: null;
		if (t.missing) {
			return (
				<>
					{seed}
					{t.region}
				</>
			);
		}

		// (Its logo, seed and name one link.)
		return (
			<>
				<LogoLink
					href={helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, season])}
					imgURL={t.imgURL}
					imgURLSmall={t.imgURLSmall}
				>
					{seed !== null ? <span className="text-body">{seed}</span> : null}
					{t.region}
				</LogoLink>
				<span className="ms-1">({helpers.formatRecord(t)})</span>
			</>
		);
	}

	// This happens if there is missing data, such as from Delete Old Data
	return "N/A";
};

const formatTeam = (
	t: View<"historyAll">["seasons"][number]["champ"],
	season: number,
	userTid: number,
) => {
	if (!t) {
		return null;
	}

	return {
		classNames: t.tid === userTid ? "table-info py-1" : "py-1",
		value: (
			<div className="d-flex align-items-center">
				<div className="d-flex align-items-center me-auto">
					{teamName(t, season)}
				</div>
				<CountBadge count={t.count} />
			</div>
		),
		searchValue: `${t.seed !== undefined ? `${t.seed}. ` : ""}${
			t.missing ? t.region : `${t.region} (${helpers.formatRecord(t)})`
		}`,
		sortValue: t.missing
			? `${t.region} ${season}`
			: `${t.region} ${t.name} ${season}`,
	};
};

const HistoryAll = ({ awards, college, seasons }: View<"historyAll">) => {
	const word = useLeagueWord(!!college);
	const title = `${word} History`;
	const titleLogo = useLeagueTitleLogo(!!college, title);
	useTitleBar({
		title,
		titleLogo,
		dropdown: college
			? {
					fields: [
						{
							key: "type",
							label: "Pro or college",
							options: COLLEGE_TYPE,
							value: "college",
						},
					],
					view: "historyAll",
				}
			: undefined,
	});
	const local = useLocal(["schoolSid", "userTid"]);
	const userTid = college
		? local.schoolSid === undefined
			? -1
			: schoolTid(local.schoolSid)
		: local.userTid;

	const cols = getCols([
		"Season",
		college
			? { ...getCols(["League Champion"])[0]!, title: "National Champion" }
			: word === "League"
				? "League Champion"
				: { ...getCols(["League Champion"])[0]!, title: `${word} Champion` },
		"Runner Up",
		...awards.map((award) => {
			return {
				desc: award.name,
				title: award.shortName,
				sortType: "name" as const,
			};
		}),
	]);

	const rows = seasons.map((s) => {
		let seasonLink;
		if (s.champ) {
			seasonLink = wrappedLink(
				helpers.leagueUrl(
					college ? ["history", s.season, "college"] : ["history", s.season],
				),
				s.season,
			);
		} else {
			// This happens if there is missing data, such as from Delete Old Data
			seasonLink = s.season;
		}

		const champEl = formatTeam(s.champ, s.season, userTid);

		const runnerUpEl = formatTeam(s.runnerUp, s.season, userTid);

		const awardsByShortName = Object.groupBy(
			s.awards,
			(award) => award.awardShortName,
		);

		return {
			key: s.season,
			data: [
				seasonLink,
				champEl,
				runnerUpEl,
				...awards.map(({ shortName }) => {
					const award = awardsByShortName[shortName];
					if (!award || !award[0]) {
						return;
					}

					return awardName(award[0], s.season, userTid);
				}),
			],
		};
	});

	return (
		<>
			<MoreLinks type="league" page="history_all" college={college} />

			<DataTable
				cols={cols}
				defaultSort={[0, "desc"]}
				defaultStickyCols={1}
				name="HistoryAll"
				pagination
				rows={rows}
			/>
		</>
	);
};

export default HistoryAll;
