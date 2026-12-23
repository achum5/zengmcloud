import clsx from "clsx";
import {
	createContext,
	useContext,
	type CSSProperties,
	type ReactNode,
} from "react";
import type { View } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { Picture, teamVars } from "../LeagueHub/FrontPage.tsx";
import { SchoolRank } from "../SchoolRank.tsx";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";

// A TEAM IN THE BOOK: a bar of its own color, its logo and its name on it, that
// its prices run on from.

// (Schools aren't in teamInfoCache, nor their colors with the teams': the
// college book brings its own.)
export type BookTeamsInfo = View<"sportsbook">["board"]["teamInfo"];
export const BookTeams = createContext<BookTeamsInfo>(undefined);

export const useBookTeams = () => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const schools = useContext(BookTeams);
	const colors = useAllTeamColors();
	return {
		teamOf: (tid: number) => {
			const t = schools?.[tid] ?? teamInfoCache[tid];
			return t && { ...t, imgURLSmall: teamInfoCache[tid]?.imgURLSmall };
		},
		colorsOf: (tid: number) => schools?.[tid]?.colors ?? colors?.[tid],
	};
};

export const TeamLogo = ({ size, tid }: { size: number; tid: number }) => {
	const { colorsOf, teamOf } = useBookTeams();
	const t = teamOf(tid);
	return (
		<TeamLogoInline
			imgURL={t?.imgURL}
			imgURLSmall={t?.imgURLSmall}
			includePlaceholderIfNoLogo
			on={bannerColors(colorsOf(tid)).bg}
			size={size}
		/>
	);
};

export const useBarStyle = () => {
	const { colorsOf } = useBookTeams();
	return (tid: number): CSSProperties => teamVars(colorsOf(tid));
};

export const TeamBar = ({
	children,
	className,
	href,
	name,
	pid,
	season,
	sub,
	tid,
	title,
}: {
	// At its far end: its score.
	children?: ReactNode;
	className?: string;
	href?: string;
	name: ReactNode;
	// A man of its: his picture in its logo's place.
	pid?: number;
	season?: number;
	sub?: ReactNode;
	tid: number;
	title?: string;
}) => {
	const style = useBarStyle()(tid);
	const Tag = href === undefined ? "div" : "a";
	return (
		<Tag
			className={clsx("sb-bar", href && "lift-link", className)}
			href={href}
			style={style}
			title={title}
		>
			{pid !== undefined && season !== undefined ? (
				<span className="sb-bar-man">
					<Picture lazy pid={pid} season={season} tid={tid} />
				</span>
			) : (
				<TeamLogo size={26} tid={tid} />
			)}
			<span className="sb-bar-words">
				<span className="sb-bar-name">
					{pid === undefined ? <SchoolRank tid={tid} /> : null} {name}
				</span>
				{sub ? <span className="sb-bar-sub">{sub}</span> : null}
			</span>
			{children}
		</Tag>
	);
};

export const bookUrl = (college: boolean) =>
	helpers.leagueUrl(college ? ["sportsbook", "college"] : ["sportsbook"]);

export const teamUrl = (tid: number, abbrev: string | undefined) =>
	helpers.leagueUrl(["roster", `${abbrev ?? ""}_${tid}`]);
