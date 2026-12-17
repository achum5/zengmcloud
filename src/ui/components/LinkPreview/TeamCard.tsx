import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { Face, InjuryBadge } from "./parts.tsx";
import type {
	LinkPreviewRanked,
	LinkPreviewTeamCard,
} from "../../../common/linkPreview.ts";

// A TEAM AT A GLANCE (a link's quick look, see LinkPreview), what the top of
// its page says: its banner in its colors with its record and place, its
// scoring each way with where it ranks, and its starting five across.

const Stat = ({
	label,
	ranked,
	value,
}: {
	label: string;
	ranked?: LinkPreviewRanked;
	value?: string;
}) =>
	ranked || value !== undefined ? (
		<div className="lp-stat">
			<div className="lp-stat-label">{label}</div>
			<div className="lp-stat-value">
				{value ?? helpers.roundStat(ranked!.value, "pts")}
				{ranked?.rank !== undefined ? (
					<span className="lp-stat-rank">{helpers.ordinal(ranked.rank)}</span>
				) : null}
			</div>
		</div>
	) : null;

// "Kon Knueppel" -> "Knueppel".
const lastName = (name: string) => {
	const i = name.indexOf(" ");
	return i > 0 ? name.slice(i + 1) : name;
};

export const TeamCard = ({ t }: { t: LinkPreviewTeamCard }) => {
	// (A school's with its conference record: "18-4, 9-2 Conf".)
	const record = helpers.formatTeamRecord(t);
	const place =
		t.place !== undefined && t.won + t.lost + (t.tied ?? 0) + (t.otl ?? 0) > 0
			? `${helpers.ordinal(t.place)} in ${t.conf}`
			: undefined;
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(t.colors)}>
				<TeamLogoInline
					imgURL={t.imgURL}
					imgURLSmall={t.imgURLSmall}
					includePlaceholderIfNoLogo
					on={bannerColors(t.colors).bg}
					size={44}
				/>
				<div className="lp-band-words">
					<div className="lp-kicker">
						{t.region} · {t.season}
					</div>
					<div className="lp-title">
						<RankTag rank={t.rank} />
						{t.name}
					</div>
					<div className="lp-band-sub">
						{[record, place, t.roundsWonText].filter(Boolean).join(" · ")}
					</div>
				</div>
				{t.ovr !== undefined ? (
					<div className="lp-band-num">
						<div className="lp-band-num-value">{t.ovr}</div>
						<div className="lp-band-num-label">Ovr</div>
					</div>
				) : null}
			</div>
			{t.pts || t.oppPts ? (
				<div className="lp-stats">
					<Stat label="PPG" ranked={t.pts} />
					<Stat label="Opp PPG" ranked={t.oppPts} />
					{t.mov !== undefined ? (
						<Stat
							label="MOV"
							value={`${t.mov > 0 ? "+" : ""}${helpers.roundStat(t.mov, "pts")}`}
						/>
					) : null}
				</div>
			) : null}
			{t.players.length > 0 ? (
				<div className="lp-five">
					{t.players.map((p) => (
						<div key={p.pid} className="lp-five-man">
							<Face pid={p.pid} season={t.season} className="lp-five-face" />
							<div className="lp-five-name">{lastName(p.name)}</div>
							<div className="lp-five-sub">
								{p.pos}
								{p.ovr !== undefined ? ` · ${p.ovr}` : null}
								<InjuryBadge injury={p.injury} />
							</div>
							<div className="lp-five-sub">
								{helpers.roundStat(p.pts, "pts")} PPG
							</div>
						</div>
					))}
				</div>
			) : null}
		</>
	);
};
