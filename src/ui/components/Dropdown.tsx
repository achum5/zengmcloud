import {
	useCallback,
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
} from "react";
import type { CSSProperties } from "react";
import {
	dropdownOptionsStateKeys,
	getDropdownOptions,
	isCollegeDropdown,
	getDropdownUrlPart,
	type DropdownLabel,
	type DropdownOption,
	type DynamicDropdownSource,
	findDropdownOption,
} from "../hooks/useDropdownOptions.tsx";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { NextPrevButtons } from "./NextPrevButtons.tsx";
import { useLocal } from "../util/local.ts";
import { useLevelSide } from "./Controller/LevelSwitch.tsx";
import { isSchoolTid } from "../../common/college.ts";
import { useSchoolRanks } from "./SchoolRank.tsx";

// An option of the college level's: a page's "College" type, every school,
// the college Watch List, a school.
const COLLEGE_KEYS = new Set([
	"college",
	"college_watch",
	"college_your_teams",
]);
const isCollegeOption = (option: DropdownOption) =>
	COLLEGE_KEYS.has(String(option.key)) ||
	(typeof option.key === "number" && isSchoolTid(option.key));

// On each side of the Pro/College switch, a dropdown offering both levels
// (Standings' type: Conference, Division... and College) keeps its side's
// options only: the other level is reached from the switch.
const forSide = (
	options: DropdownOption[],
	side: "pro" | "college" | undefined,
) => {
	if (side === undefined) {
		return options;
	}
	const college = options.filter(isCollegeOption);
	if (college.length === 0 || college.length === options.length) {
		return options;
	}
	return side === "college"
		? college
		: options.filter((option) => !isCollegeOption(option));
};

type DropdownButtons = "forward" | "reverse";

export type TitleBarDropdownField<Key extends string = string> = {
	key: Key;
	value: number | string;

	// Next/previous buttons next to the dropdown. Teams default to "forward", seasons default to "reverse" because they are listed newest first, and anything else defaults to no buttons.
	buttons?: DropdownButtons;

	// Shown even with only one option (otherwise there is nothing to pick, so it's left out).
	alwaysShow?: boolean;

	// A field of a college page whose values don't say so (a conference):
	// the page's seasons are the college's.
	college?: boolean;

	// The page's title is this dropdown: drawn at the title's size in its
	// place (the tournaments' "Conference Tournaments ▾"), the page's other
	// fields after it as usual.
	asTitle?: boolean;
} & (
	| {
			options: DynamicDropdownSource;

			// Accessible name of the dropdown, since there is no visible label. Defaults to a name based on options.type.
			label?: string;
	  }
	| {
			options: DropdownOption[];
			label: string;
	  }
);

const DYNAMIC_SOURCE_LABELS: Record<DynamicDropdownSource["type"], string> = {
	teams: "Team",
	seasons: "Season",
	upcomingSeasons: "Season",
};

const getLabel = (field: TitleBarDropdownField) => {
	if (field.label !== undefined) {
		return field.label;
	}

	if (Array.isArray(field.options)) {
		throw new Error("Should never happen");
	}

	return DYNAMIC_SOURCE_LABELS[field.options.type];
};

export type TitleBarDropdown = {
	fields: TitleBarDropdownField[];

	// Receives the URL part for each field, keyed by field key, with the newly selected value for the field that changed
	getUrl: (values: Record<string, number | string>) => string;
};

const getButtons = (
	field: TitleBarDropdownField,
): DropdownButtons | undefined => {
	if (field.buttons !== undefined) {
		return field.buttons;
	}

	if (Array.isArray(field.options)) {
		return undefined;
	}

	if (field.options.type === "teams") {
		return "forward";
	}

	return "reverse";
};

// This assumes that when val is an array, it is already sorted by minWidth ascending
export const getResponsiveValue = (val: DropdownLabel, windowWidth: number) => {
	if (Array.isArray(val)) {
		return val.findLast((row) => windowWidth >= row.minWidth)!.text;
	}

	return val;
};

const getResponsiveValue2 = (val: DropdownLabel) => {
	return getResponsiveValue(val, window.innerWidth);
};

// A RANKED SCHOOL WITH ITS TOP 25 RANK FIRST ("#3 Kentucky", "#3 Kentucky
// Wildcats"), as the roster's "AP Top 25: #3". Only the text shown: the
// option's value, its URL part and the page's tab title stay the school's.
// An option with `fit` is spelled out ("Kentucky Wildcats") in the list,
// and when it is the one shown, unless `short` ("Kentucky") is asked for.
const optionText = (
	option: DropdownOption,
	ranks: ReadonlyMap<number, number> | undefined,
	short = false,
) => {
	const text = option.fit
		? short
			? option.fit.short
			: option.fit.full
		: getResponsiveValue2(option.label);
	const rank =
		ranks !== undefined && typeof option.key === "number"
			? ranks.get(option.key)
			: undefined;
	return rank !== undefined ? `#${rank} ${text}` : text;
};

const isSeasonField = (field: TitleBarDropdownField) =>
	field.key === "season" ||
	(!Array.isArray(field.options) &&
		(field.options.type === "seasons" ||
			field.options.type === "upcomingSeasons"));

const TITLE_CLASS_NAME = "dropdown-select dropdown-select-title";

// Chrome 123, Firefox 152, Safari 26.2 - use this always, get rid of manual width calculation
const SUPPORTS_FIELD_SIZING_CONTENT = CSS.supports("field-sizing", "content");

const selectClassName = (asTitle: boolean | undefined) =>
	asTitle ? TITLE_CLASS_NAME : "dropdown-select";

// Where a select is measured: a title's in the title, whose size it takes.
const measureParent = (
	select: HTMLSelectElement | null,
	asTitle: boolean | undefined,
) => (asTitle ? select?.parentElement : undefined) ?? document.body;

// The width a select needs to show text, measured in a copy of it.
const measureSelectWidth = (
	text: string,
	className: string,
	parent: HTMLElement,
) => {
	const el = document.createElement("select");
	el.style.display = "inline";
	el.className = className;
	const el2 = document.createElement("option");
	el2.textContent = text;
	el.append(el2);
	parent.append(el);
	const width = el.offsetWidth;
	parent.removeChild(el);
	return width;
};

const Select = ({
	alwaysShow,
	asTitle,
	buttons,
	handleChange,
	label,
	options,
	ranks,
	value,
}: {
	alwaysShow?: boolean;
	asTitle?: boolean;
	buttons: DropdownButtons | undefined;
	handleChange: (option: DropdownOption) => void;
	label: string;
	options: DropdownOption[];
	ranks?: ReadonlyMap<number, number>;
	value: number | string;
}) => {
	const selectRef = useRef<HTMLSelectElement>(null);

	const currentOption = findDropdownOption(options, value);

	// The shown option's short text: its full one doesn't fit on the title
	// bar's lines.
	const [short, setShort] = useState(false);
	const shownText = currentOption
		? optionText(currentOption, ranks, short)
		: "";

	const updateWidth = useCallback(() => {
		if (SUPPORTS_FIELD_SIZING_CONTENT) {
			return;
		}

		const width = measureSelectWidth(
			currentOption ? optionText(currentOption, ranks, short) : "",
			selectClassName(asTitle),
			measureParent(selectRef.current, asTitle),
		);

		if (selectRef.current) {
			selectRef.current.style.width = `${width}px`;
		}
	}, [asTitle, currentOption, ranks, short]);

	useLayoutEffect(() => {
		updateWidth();
	}, [updateWidth]);

	// SPELLED OUT WHENEVER THERE'S ROOM. Tried both ways before paint: the
	// full text fits when the title bar takes no more lines with it than
	// with the short one and nothing runs past the bar's edge. Again when
	// the window's width changes.
	const fullText = currentOption?.fit
		? optionText(currentOption, ranks)
		: undefined;
	const shortText = currentOption?.fit
		? optionText(currentOption, ranks, true)
		: undefined;
	useLayoutEffect(() => {
		if (fullText === undefined || shortText === undefined) {
			setShort(false);
			return;
		}

		let lastWidth: number | undefined;
		const decide = () => {
			const select = selectRef.current;
			const bar = select?.closest<HTMLElement>(".title-bar");
			const textNode = select?.selectedOptions[0]?.firstChild;
			if (!select || !bar || !textNode || textNode.nodeType !== 3) {
				return;
			}
			if (window.innerWidth === lastWidth) {
				return;
			}
			lastWidth = window.innerWidth;

			const shown = textNode.nodeValue;
			const shownWidth = select.style.width;
			const tryText = (text: string) => {
				textNode.nodeValue = text;
				if (!SUPPORTS_FIELD_SIZING_CONTENT) {
					select.style.width = `${measureSelectWidth(text, selectClassName(asTitle), measureParent(select, asTitle))}px`;
				}
				const barRect = bar.getBoundingClientRect();
				return {
					height: barRect.height,
					over: select.getBoundingClientRect().right > barRect.right + 0.5,
				};
			};
			const withShort = tryText(shortText);
			const withFull = tryText(fullText);
			textNode.nodeValue = shown;
			select.style.width = shownWidth;

			setShort(withFull.over || withFull.height > withShort.height + 0.5);
		};

		decide();
		window.addEventListener("resize", decide);
		return () => {
			window.removeEventListener("resize", decide);
		};
	}, [asTitle, fullText, shortText]);

	useEffect(() => {
		if (SUPPORTS_FIELD_SIZING_CONTENT) {
			return;
		}

		// Currently there is a different font size defined for .dropdown-select based on this media query, so recompute the width when appropriate. Coincidentally, 768 is also
		const widthsToCheck = new Set([768]);

		// Also check any other widths where there is a breakpoint in the text of one of the options for this dropdown
		for (const { label } of options) {
			if (Array.isArray(label)) {
				for (const { minWidth } of label) {
					if (minWidth > -Infinity) {
						widthsToCheck.add(minWidth);
					}
				}
			}
		}

		// Use one media query per cutoff. At the time of writing, there is only ever one, at 768px. This is more efficient than listening for the window resize event and updating every time it changes.
		const mediaQueryLists = Array.from(widthsToCheck).map((widthToCheck) => {
			const mediaQueryList = window.matchMedia(
				`(min-width: ${widthToCheck}px)`,
			);
			mediaQueryList.addEventListener("change", updateWidth);
			return mediaQueryList;
		});

		return () => {
			for (const mediaQueryList of mediaQueryLists) {
				mediaQueryList.removeEventListener("change", updateWidth);
			}
		};
	}, [options, updateWidth]);

	const style: CSSProperties | undefined = SUPPORTS_FIELD_SIZING_CONTENT
		? {
				fieldSizing: "content",
			}
		: undefined;

	if (options.length === 0 || (options.length === 1 && !alwaysShow)) {
		return null;
	}

	const select = (
		<select
			aria-label={label}
			value={String(value)}
			className={selectClassName(asTitle)}
			onChange={(event) => {
				const option = findDropdownOption(options, event.currentTarget.value);
				if (option) {
					handleChange(option);
				}
			}}
			ref={selectRef}
			style={style}
		>
			{options.map((option) => {
				return (
					<option key={option.key} value={String(option.key)}>
						{option === currentOption ? shownText : optionText(option, ranks)}
					</option>
				);
			})}
		</select>
	);

	// The title's: in the title bar's heading, on its own.
	if (asTitle) {
		return select;
	}

	return (
		<div className="d-flex dropdown-select-wrapper">
			{buttons && options.length > 1 ? (
				<NextPrevButtons
					currentItem={currentOption}
					items={options}
					onChange={handleChange}
					reverse={buttons === "reverse"}
					style={{ marginLeft: 2 }}
				/>
			) : null}
			{select}
		</div>
	);
};

// asTitle: only the field that is the page's title (TitleBar draws it in
// its heading); otherwise every other field.
export const Dropdown = ({
	asTitle = false,
	dropdown,
}: {
	asTitle?: boolean;
	dropdown: TitleBarDropdown;
}) => {
	const state = useLocal([...dropdownOptionsStateKeys]);

	const college = isCollegeDropdown(dropdown.fields);
	const side = useLevelSide();
	const fieldOptions = dropdown.fields.map((field) =>
		forSide(
			getDropdownOptions(field.options, state, field.value, college),
			side,
		),
	);

	// The schools' ranks now - not on a page of another season (a past
	// roster), whose polls aren't kept.
	const schoolRanks = useSchoolRanks();
	const otherSeason = dropdown.fields.some(
		(field) =>
			isSeasonField(field) &&
			(typeof field.value === "number" || /^\d+$/.test(field.value)) &&
			Number(field.value) !== state.season,
	);

	const handleChange = (i: number, newOption: DropdownOption) => {
		const values: Record<string, number | string> = {};
		for (const [j, field] of dropdown.fields.entries()) {
			values[field.key] =
				i === j
					? (newOption.urlPart ?? newOption.key)
					: getDropdownUrlPart(fieldOptions[j]!, field.value);
		}

		realtimeUpdate([], dropdown.getUrl(values));
	};

	return (
		<>
			{dropdown.fields.map((field, i) => {
				if (!!field.asTitle !== asTitle) {
					return null;
				}
				return (
					<Select
						key={field.key}
						alwaysShow={field.alwaysShow}
						asTitle={field.asTitle}
						buttons={getButtons(field)}
						handleChange={(option) => handleChange(i, option)}
						label={getLabel(field)}
						options={fieldOptions[i]!}
						ranks={
							!otherSeason &&
							!Array.isArray(field.options) &&
							field.options.type === "teams"
								? schoolRanks
								: undefined
						}
						value={field.value}
					/>
				);
			})}
		</>
	);
};
