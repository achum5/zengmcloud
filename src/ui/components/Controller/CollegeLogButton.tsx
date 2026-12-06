import { useState } from "react";
import { ButtonGroup, Dropdown } from "react-bootstrap";
import { copyToClipboard } from "../../util/copyToClipboard.ts";
import { useLocal } from "../../util/local.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// The college speed log (worker collegeLevel/speedLog.ts), always on in a
// league running its college level: Copy log in the top bar while college
// is still being built (Alex 12-06), so a phone's numbers can be pasted
// without a trip to the College Test page.

// A phone won't send much more than this in one message: a long log is
// copied in parts, newest first.
const PART_CHARS = 24_000;

const partsOf = (lines: string[]) => {
	const parts: string[][] = [];
	let part: string[] = [];
	let chars = 0;
	for (let i = lines.length - 1; i >= 0; i--) {
		const line = lines[i]!;
		if (part.length > 0 && chars + line.length + 1 > PART_CHARS) {
			parts.push(part);
			part = [];
			chars = 0;
		}
		part.unshift(line);
		chars += line.length + 1;
	}
	if (part.length > 0) {
		parts.push(part);
	}
	return parts.map((p) => p.join("\n"));
};

const CollegeLogButton = () => {
	const { collegeLevel } = useLocal(["collegeLevel"]);
	const [parts, setParts] = useState<string[] | undefined>();

	if (!collegeLevel) {
		return null;
	}

	const copy = async (text: string) => {
		if (await copyToClipboard(text)) {
			showNotification({ type: "success", text: "Copied" });
		}
	};

	return (
		<Dropdown
			as={ButtonGroup}
			align="end"
			className="ms-2 flex-shrink-0"
			onToggle={async (show) => {
				if (show) {
					setParts(undefined);
					const state = await toWorker("main", "collegeTestState", undefined);
					setParts(partsOf(state.lines));
				}
			}}
		>
			<Dropdown.Toggle variant="light-bordered" size="sm" title="Speed log">
				Log
			</Dropdown.Toggle>
			<Dropdown.Menu>
				{parts === undefined ? (
					<Dropdown.ItemText>Loading...</Dropdown.ItemText>
				) : parts.length === 0 ? (
					<Dropdown.ItemText>No log yet</Dropdown.ItemText>
				) : parts.length === 1 ? (
					<Dropdown.Item onClick={() => copy(parts[0]!)}>
						Copy log
					</Dropdown.Item>
				) : (
					parts.map((text, i) => (
						<Dropdown.Item key={i} onClick={() => copy(text)}>
							Copy log {i + 1}
							{i === 0 ? " (newest)" : ""}
						</Dropdown.Item>
					))
				)}
				{parts && parts.length > 0 ? (
					<>
						<Dropdown.Divider />
						<Dropdown.Item
							onClick={async () => {
								await toWorker("main", "collegeTestSetLog", {
									on: false,
									clear: true,
								});
								setParts([]);
							}}
						>
							Clear log
						</Dropdown.Item>
					</>
				) : null}
			</Dropdown.Menu>
		</Dropdown>
	);
};

export default CollegeLogButton;
