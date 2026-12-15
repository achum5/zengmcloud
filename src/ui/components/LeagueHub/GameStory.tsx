import { useEffect, useMemo, useState } from "react";
import type { GameStoryData } from "../../../worker/views/dailyScheduleHub.ts";
import { toWorker } from "../../util/toWorker.ts";
import { helpers } from "../../util/helpers.ts";
import { linkifyRecap, type RecapLink } from "../../util/linkifyRecap.ts";
import { Markdown } from "../Markdown.tsx";
import {
	bigNumbers,
	Highlight,
	PicLogo,
	Picture,
	PlayHost,
	PlayMark,
	playTitle,
	showPlay,
	teamVars,
	useColorsOf,
} from "./FrontPage.tsx";
import { Logo } from "./GameCard.tsx";
import { useHubTeam } from "./hubTeams.ts";
import { byTeam, parseStory } from "./storyParts.ts";

// A GAME'S STORY ON ITS BOX SCORE: the headline and its first paragraph,
// the whole game in a few sentences. Behind Show more (Alex), each side's
// best man (a tap from his best play), the game's plays in 3D, the rest of
// the story and its closing parts (see worker/util/recapWire.ts: a "### "
// heading each, a team's line led by its name) side by side, a team a
// column. A note written in by hand reads the same way, as far as it has
// the parts.

export const GameStory = ({
	boxScore,
	links,
	order,
}: {
	boxScore: any;
	links: RecapLink[];
	// The teams as the score shows them, left to right.
	order: [number, number];
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const [data, setData] = useState<GameStoryData | undefined>();
	const [open, setOpen] = useState(false);
	// (Its men and plays fetched once it's opened.)
	useEffect(() => {
		let live = true;
		setData(undefined);
		if (!open) {
			return;
		}
		(async () => {
			const out = await toWorker("main", "getGameStory", boxScore.gid);
			if (live) {
				setData(out);
			}
		})();
		return () => {
			live = false;
		};
	}, [boxScore.gid, open]);
	const story = useMemo(() => parseStory(boxScore.note ?? ""), [boxScore.note]);
	if (!story) {
		return null;
	}
	const link = (md: string) =>
		links.length > 0 ? linkifyRecap(md, links) : md;
	const teams = order.map((tid) =>
		boxScore.teams.find((t: any) => t.tid === tid),
	);
	const names = teams.map((t: any) => t?.name ?? "");
	const partOf = (title: string) => story.parts.find((x) => x.title === title);
	const rows = [
		["Takeaway", byTeam(partOf("Takeaways"), names)],
		["Up next", byTeam(partOf("Up next"), names)],
	] as const;
	const ones = ["Key moment", "Key stat"]
		.map((title) => [title, partOf(title)?.lines.join(" ")] as const)
		.filter(([, text]) => text);
	return (
		<div className="gs">
			<div className="recap-headline">
				<Markdown>{link(story.headline)}</Markdown>
			</div>
			{story.lede ? (
				<div className="recap-body">
					<Markdown>{link(story.lede)}</Markdown>
				</div>
			) : null}
			{!open ? (
				<button
					type="button"
					className="recap-more"
					onClick={() => setOpen(true)}
				>
					Show more
					<span className="tb-caret" />
				</button>
			) : null}
			{open && data && data.leaders.length > 0 ? (
				<div className="gs-men">
					{order.map((tid) => {
						const l = data.leaders.find((x) => x.tid === tid);
						if (!l) {
							return <div key={tid} />;
						}
						const t = teamOf(tid);
						const pic = (
							<>
								<PicLogo url={t?.imgURL} />
								<span className="fp-hl-face">
									<Picture
										pid={l.line.pid}
										season={boxScore.season}
										tid={tid}
									/>
								</span>
							</>
						);
						return (
							<div key={tid} className="gs-man">
								{l.play ? (
									<button
										type="button"
										className="gs-man-pic"
										style={teamVars(colorsOf(tid))}
										onClick={() => showPlay(l.play)}
										aria-label={`Play ${playTitle(l.play)}`}
									>
										{pic}
										<PlayMark />
									</button>
								) : (
									<div className="gs-man-pic" style={teamVars(colorsOf(tid))}>
										{pic}
									</div>
								)}
								<div className="gs-man-text">
									<a
										className="gs-man-name"
										href={helpers.leagueUrl(["player", l.line.pid])}
									>
										{l.line.name}
									</a>
									<div className="gs-man-nums">
										{bigNumbers(l.line).map(([n, label]) => (
											<span key={label} className="gs-num">
												<b>{n}</b>
												<span>{label}</span>
											</span>
										))}
									</div>
									<div className="gs-man-sub">
										{[
											["FG", `${l.line.fg}-${l.line.fga}`],
											[
												"3PT",
												l.line.tpa > 0 ? `${l.line.tp}-${l.line.tpa}` : "",
											],
											[
												"FT",
												l.line.fta > 0 ? `${l.line.ft}-${l.line.fta}` : "",
											],
										]
											.filter(
												([label, text]) =>
													text !== "" &&
													!bigNumbers(l.line).some(
														([, shown]) => shown === label,
													),
											)
											.map(([label, text]) => `${text} ${label}`)
											.join(", ")}
									</div>
								</div>
							</div>
						);
					})}
				</div>
			) : null}
			{open && data && data.plays.length > 0 ? (
				<div className="gs-plays-box">
					<h3 className="lh-section-title">Plays of the game</h3>
					<div className="fp-hl-row gs-plays">
						{data.plays.map((p) => (
							<Highlight key={p.i} play={p} season={boxScore.season} />
						))}
					</div>
				</div>
			) : null}
			{open && story.more ? (
				<div className="recap-body gs-more">
					<Markdown>{link(story.more)}</Markdown>
				</div>
			) : null}
			{open && (rows.some(([, by]) => by.some(Boolean)) || ones.length > 0) ? (
				<div className="gs-close">
					<span />
					{teams.map((t: any, i: number) => (
						<span key={i} className="gs-close-team">
							<Logo url={teamOf(order[i]!)?.imgURL} size={18} />
							{t?.name}
						</span>
					))}
					{rows.map(([label, by]) =>
						by.some(Boolean) ? (
							<div key={label} className="gs-close-row">
								<span className="gs-close-label">{label}</span>
								{by.map((text, i) => (
									<div key={i} className="gs-close-cell">
										{text ? <Markdown>{link(text)}</Markdown> : null}
									</div>
								))}
							</div>
						) : null,
					)}
					{ones.map(([label, text]) => (
						<div key={label} className="gs-close-row gs-close-one">
							<span className="gs-close-label">{label}</span>
							<div className="gs-close-cell">
								<Markdown>{link(text!)}</Markdown>
							</div>
						</div>
					))}
				</div>
			) : null}
			{open ? <PlayHost /> : null}
		</div>
	);
};
