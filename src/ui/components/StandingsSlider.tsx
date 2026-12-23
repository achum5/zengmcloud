import { startTransition, useEffect, useMemo, useRef, useState } from "react";
import type { View } from "../../common/types.ts";
import {
	nightIndex,
	nightLabel,
	type PickedNight,
} from "../util/standingsNight.ts";
import { toWorker } from "../util/toWorker.ts";
import { NextPrevButtons } from "./NextPrevButtons.tsx";

type Props = View<"standings">;
type Shown = Pick<Props, "rankingGroups" | "showTiebreakers">;

const askWorker = (ask: {
	season: number;
	through: number;
	college: boolean;
	cid: number | undefined;
}) => toWorker("main", "standingsThrough", ask);

// The page as of the night the slider is on: the page itself on the last one,
// otherwise that night's tables, asked of the worker as the slider moves (one
// at a time, always the latest place it got to).
export const useStandingsNight = (
	props: Props,
	// The college conference shown.
	cid: number | undefined,
) => {
	const { nights, season } = props;
	const [picked, setPicked] = useState<PickedNight | undefined>();
	const index = nights ? nightIndex(nights, season, picked) : -1;
	const night = nights && index < nights.length - 1 ? nights[index] : undefined;

	// What these tables are of, besides the night.
	const page = `${season}:${cid}`;
	const key = night ? `${page}:${night.through}` : undefined;
	const [asOf, setAsOf] = useState<
		{ key: string; page: string; props: Props; tables: Shown } | undefined
	>();
	const wanted = useRef<
		| {
				key: string;
				page: string;
				props: Props;
				ask: Parameters<typeof askWorker>[0];
		  }
		| undefined
	>(undefined);
	const asking = useRef(false);

	useEffect(() => {
		if (!night || key === undefined) {
			wanted.current = undefined;
			setAsOf(undefined);
			return;
		}
		wanted.current = {
			key,
			page,
			props,
			ask: { season, through: night.through, college: cid !== undefined, cid },
		};
		if (asking.current) {
			return;
		}
		const keepUp = async () => {
			asking.current = true;
			try {
				let answered: string | undefined;
				while (wanted.current && wanted.current.key !== answered) {
					const { ask, ...asked } = wanted.current;
					const tables = await askWorker(ask);
					answered = asked.key;
					if (wanted.current?.page === asked.page) {
						// (The slider moves on under the finger while they're drawn.)
						startTransition(() => {
							setAsOf({ ...asked, tables });
						});
					}
				}
			} finally {
				asking.current = false;
			}
		};
		keepUp();
		// (A past night's tables don't change as more games are played.)
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [key]);
	useEffect(
		() => () => {
			wanted.current = undefined;
		},
		[],
	);

	// (The same object while only the slider moves: the tables aren't drawn
	// again for that.)
	const past = night !== undefined;
	const shown = useMemo(
		() =>
			past && asOf
				? // (On the way to another season or conference: still the last one.)
					{ ...(asOf.page === page ? props : asOf.props), ...asOf.tables }
				: props,
		[asOf, page, past, props],
	);

	return {
		shown,
		waiting: key !== undefined && asOf?.key !== key,
		slider: (
			<StandingsSlider
				index={index}
				nights={nights}
				onChange={(i) => {
					const to = nights?.[i];
					setPicked(
						to && i < nights.length - 1
							? { season, day: to.day, date: to.date }
							: undefined,
					);
				}}
				played={props.showTiebreakers}
			/>
		),
	};
};

const StandingsSlider = ({
	index,
	nights,
	onChange,
	played,
}: {
	index: number;
	nights: Props["nights"];
	onChange: (index: number) => void;
	played: boolean;
}) => {
	if (nights ? nights.length < 2 : !played) {
		return null;
	}
	const label = nights ? nightLabel(nights[index]!) : "Box scores not saved";
	const last = nights ? nights.length - 1 : 1;
	return (
		<div className="standings-slider d-flex align-items-center gap-2 mb-2">
			<NextPrevButtons
				currentItem={nights ? index : undefined}
				disabled={!nights}
				items={nights ? nights.map((_, i) => i) : []}
				onChange={onChange}
				style={{ flexShrink: 0 }}
			/>
			<input
				aria-label="Standings as of"
				aria-valuetext={label}
				className="form-range"
				disabled={!nights}
				max={last}
				min={0}
				onChange={(event) => {
					onChange(Number(event.target.value));
				}}
				step={1}
				title="Standings as of"
				type="range"
				value={nights ? index : last}
			/>
			<div className="standings-slider-night">{label}</div>
		</div>
	);
};
