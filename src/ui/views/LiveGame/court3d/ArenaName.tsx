import { useEffect, useRef } from "react";
import { TeamLogoInline } from "../../../components/TeamLogoInline.tsx";
import type { ArenaLooks } from "../../../../common/types.ts";
import { gameVenueName, siteOf } from "./neutralSite.ts";

// THE BUILDING'S NAME, low on the left over the game's opening shot of it (see
// scene.ts arenaNamedAt), and the town it is in - what Team Info calls it, or, with
// nothing to call it by, its town's own, as its signs have it (see jumbotron.ts
// arenaSign).

export type ArenaNamed = {
	name: string;
	town?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	abbrev?: string;
};

export const arenaNamed = (
	arena: ArenaLooks | undefined,
	home: (Omit<ArenaNamed, "name" | "town"> & { region?: string; tid?: number }) | undefined,
	season?: number,
): ArenaNamed | undefined => {
	const site = siteOf(arena);
	const named = gameVenueName(home, season, arena);
	const at = site ?? named;
	const name = site ? site.arena : named?.name;
	const region = site?.city ?? home?.region;
	if (!name && !region) {
		return undefined;
	}
	// (On a neutral floor, nobody's logo on it.)
	const { colors, imgURL, imgURLSmall, abbrev } = (!site && home) || {};
	return {
		name: name || `${region} Arena`,
		...(name && at?.city
			? { town: [at.city, at.state].filter(Boolean).join(", ") }
			: {}),
		...(colors ? { colors, imgURL, imgURLSmall, abbrev } : {}),
	};
};

export const ArenaName = ({ info, on }: { info: ArenaNamed; on: boolean }) => {
	const ref = useRef<HTMLDivElement | null>(null);
	useEffect(() => {
		if (on) {
			ref.current?.animate?.(
				[
					{ opacity: 0, transform: "translateX(-1.4em)" },
					{ opacity: 1, transform: "translateX(0)" },
				],
				{ duration: 260, easing: "cubic-bezier(.2,.8,.2,1)" },
			);
		}
	}, [on]);
	const main = info.colors?.[0] ?? "#3a3a44";
	const accent = info.colors?.[1] ?? "#9a9aa6";
	return (
		<div
			ref={ref}
			style={{
				position: "absolute",
				left: "3.5cqw",
				bottom: "5cqw",
				maxWidth: "93cqw",
				display: "flex",
				alignItems: "stretch",
				fontFamily: "system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
				fontSize: "clamp(11px, 2.1cqw, 22px)",
				lineHeight: 1,
				borderRadius: 4,
				overflow: "hidden",
				boxShadow: "0 4px 14px rgba(0,0,0,.6)",
				pointerEvents: "none",
				opacity: on ? 1 : 0,
				transition: "opacity 200ms",
			}}
		>
			{info.colors ? (
				<div
					style={{
						display: "flex",
						alignItems: "center",
						padding: "0.35em 0.6em",
						background: main,
						borderRight: `0.18em solid ${accent}`,
					}}
				>
					<TeamLogoInline
						alt={info.abbrev}
						imgURL={info.imgURL}
						imgURLSmall={info.imgURLSmall}
						on={main}
						style={{ height: "2.3em", width: "2.3em" }}
					/>
				</div>
			) : null}
			<div
				style={{
					display: "flex",
					flexDirection: "column",
					justifyContent: "center",
					gap: "0.3em",
					padding: "0.6em 0.9em 0.6em 0.7em",
					background: "rgba(10, 10, 14, 0.92)",
					color: "#fff",
				}}
			>
				<span style={{ fontSize: "1.45em", fontWeight: 800 }}>{info.name}</span>
				{info.town ? (
					<span
						style={{ fontSize: "0.85em", fontWeight: 600, color: "#cfcbd6" }}
					>
						{info.town}
					</span>
				) : null}
			</div>
		</div>
	);
};
