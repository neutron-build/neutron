import { allTexts, designPage, isLive, listItems } from "../../../dist/store.js";
import { imageFile } from "../fixture.mjs";
import { PHONE, scenario } from "../harness.mjs";
import { addImageByButton } from "./editor.mjs";

const site = (page) => page.frameLocator("[data-edit-frame]");
const saveButton = (page) => page.locator("[data-edit-save]");

/** Marks the framed page, so `ready` can tell when a new one has loaded. */
const mark = (page) => site(page).locator("body").evaluate(() => { window.cmsTestOld = true; });

/** Waits for a freshly loaded framed page to be bound for editing. */
async function ready(t, page) {
  await t.eventually(async () => {
    const frame = page.frames().find((one) => one !== page.mainFrame());
    return frame && !(await frame.evaluate(() => window.cmsTestOld === true)) && (await site(page).locator("[data-cms-field]").count()) > 0;
  }, "the framed site becomes editable", 8000);
}

async function typeInto(page, locator, text) {
  await locator.click({ force: true });
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.type(text);
}

async function saveEdits(t, page) {
  await mark(page);
  await saveButton(page).click();
  await t.seeText(page.locator("[data-edit-state]"), "Saved");
  await ready(t, page);
}

scenario("edit site: text, list fields, add, move, remove, Save and Discard", async (t) => {
  const page = await t.page();
  await t.go(page, "/n-admin/edit");
  await ready(t, page);
  await t.seeText(page.locator("[data-edit-state]"), "Click any text or image");
  t.check(await saveButton(page).isDisabled(), "Save waits for a change");

  await typeInto(page, site(page).locator("[data-cms-text=tagline]"), "Tagline typed in place");
  await t.seeText(page.locator("[data-edit-state]"), "Unsaved changes");
  t.check(!(await saveButton(page).isDisabled()), "a change enables Save");

  // A list item: its name in place, its link in the bar.
  await site(page).locator("[data-cms-item='team.0'] [data-cms=name]").click({ force: true });
  const tools = page.locator("[data-edit-tools]");
  await t.visible(tools.getByText("Team"), "the bar names the list");
  await tools.getByLabel("Site").fill("ada.dev");
  await t.fits(page, "edit site with the bar");
  await typeInto(page, site(page).locator("[data-cms-item='team.0'] [data-cms=name]"), "Ada L.");

  await tools.getByRole("button", { name: "Add another" }).click();
  await t.eventually(async () => (await site(page).locator("[data-cms-item]").count()) === 3, "Add puts a new item on the page");
  await page.keyboard.type("Linus");
  await tools.getByRole("button", { name: "Move earlier" }).click();
  await saveEdits(t, page);
  t.equal(listItems("team").map((item) => item.name).join(","), "Linus,Ada L.,Grace", "the new item is saved where it was moved");
  t.equal(listItems("team").find((item) => item.name === "Ada L.")?.site, "https://ada.dev", "the link from the bar is saved and completed");
  t.equal(allTexts().tagline, "Tagline typed in place", "the text is saved");

  await site(page).locator("[data-cms-item='team.2'] [data-cms=name]").click({ force: true });
  await tools.getByRole("button", { name: "Remove this" }).click();
  t.equal(await site(page).locator("[data-cms-item]").count(), 2, "Remove takes it off the page");
  page.answers.push(true);
  await mark(page);
  await page.locator("[data-edit-discard]").click();
  await ready(t, page);
  t.equal(await site(page).locator("[data-cms-item]").count(), 3, "Discard brings it back");
  t.equal(listItems("team").length, 3, "and nothing was saved");

  // An image is clicked to replace it.
  const photo = site(page).locator("[data-cms-item='team.1'] img[data-cms=photo]");
  await addImageByButton(t, page, imageFile(t.fixture.files, "team.png"), { click: () => photo.click({ force: true }) });
  await t.eventually(async () => !(await saveButton(page).isDisabled()), "the upload finishes");
  await saveEdits(t, page);
  t.check(listItems("team")[1].photo.startsWith("/n-admin/media/"), "the new photo is saved");
  await t.visible(page.locator("[data-edit-history]"), "History shows after a save");

  // Links to other sites are off while editing.
  await site(page).getByRole("link", { name: "Elsewhere" }).click({ force: true });
  await t.seeText(page.locator("[data-edit-state]"), "Links to other sites are off while editing.");
});

scenario("edit site: on a phone the bar wraps and the page fits", async (t) => {
  const page = await t.page({ size: PHONE });
  await t.go(page, "/n-admin/edit");
  await ready(t, page);
  await site(page).locator("[data-cms-item='team.0'] [data-cms=name]").tap({ force: true });
  await t.visible(page.locator("[data-edit-tools]").getByLabel("Site"), "the bar shows the item's link");
  await t.fits(page, "edit site on a phone");
  const frame = await page.locator("[data-edit-frame]").boundingBox();
  t.check(frame.height > 200, `the site keeps room on a phone (${Math.round(frame.height)}px)`);
});

scenario("edit site: a designed draft is edited and published from its bar", async (t) => {
  const visitor = await t.page({ owner: false });
  const before = await visitor.goto(`${t.origin}/portfolio`);
  t.equal(before.status(), 404, "a draft design is not on the site");

  const page = await t.page();
  await t.go(page, "/n-admin/pages");
  await page.getByRole("link", { name: "Portfolio" }).click();
  await t.seeText(page.locator(".edit-top .status"), "Draft");
  await ready(t, page);
  await typeInto(page, site(page).locator("[data-cms-text=intro]"), "Written on the draft");
  await page.getByRole("button", { name: "Publish" }).click();
  await t.seeText(page.locator(".edit-top .status"), "Live");
  t.equal(allTexts().intro, "Written on the draft", "Publish saved the edit first");
  t.check(isLive(designPage("portfolio")), "and published the page");
  const after = await visitor.goto(`${t.origin}/portfolio`);
  t.equal(after.status(), 200, "the page is on the site now");
  await t.seeText(visitor.locator("p"), "Written on the draft");
  await t.visible(page.getByRole("button", { name: "Unpublish" }), "Unpublish is offered");
});

scenario("edit site: the bar links to the list's own page, warning about unsaved changes", async (t) => {
  const page = await t.page();
  await t.go(page, "/n-admin/edit");
  await ready(t, page);
  await site(page).locator("[data-cms-item='team.0'] [data-cms=name]").click({ force: true });
  const link = page.locator("[data-edit-tools]").getByRole("link", { name: "Edit list" });
  await t.visible(link, "a list item offers its list's page");
  t.equal(await link.getAttribute("href"), "/n-admin/lists/team", "and links to it");

  await typeInto(page, site(page).locator("[data-cms-item='team.0'] [data-cms=name]"), "Changed, not saved");
  let asked = "";
  page.once("dialog", (dialog) => { asked = dialog.message(); });
  page.answers.push(false);
  await link.click();
  await t.eventually(() => asked.includes("unsaved changes"), "leaving with changes asks first");
  t.check(page.url().endsWith("/n-admin/edit"), "and staying keeps the page");

  page.answers.push(true);
  await link.click();
  await page.waitForURL(/\/n-admin\/lists\/team$/);
  await t.visible(page.getByRole("heading", { name: "Team" }), "going opens the list page");
});

scenario("edit site: an empty list marked on the page offers Add, and the first item is saved", async (t) => {
  const page = await t.page();
  await t.go(page, "/n-admin/edit");
  await ready(t, page);
  const addPress = site(page).getByRole("button", { name: "Add to Press" });
  await t.visible(addPress, "an empty marked list offers Add");
  if (t.browserName === "chrome") await t.shot(page, "edit-site-empty-list-desktop-light");
  await addPress.click();
  const tools = page.locator("[data-edit-tools]");
  await t.visible(tools.getByText("Press"), "the new item is selected in the bar");
  await page.keyboard.type("The Daily");
  await tools.getByLabel("Link").fill("https://daily.example.com");
  await saveEdits(t, page);
  t.equal(listItems("press").length, 1, "the first item is saved");
  t.equal(listItems("press")[0].outlet, "The Daily", "with what was typed in place");
  await t.visible(site(page).locator("[data-cms-item='press.0']"), "and the site shows it");
  t.equal(await site(page).getByRole("button", { name: "Add to Press" }).count(), 0, "a list with items has no empty Add");

  // A photo list asks for the image first.
  const addShot = site(page).getByRole("button", { name: "Add to Shots" });
  await addImageByButton(t, page, imageFile(t.fixture.files, "shot.png"), { click: () => addShot.click() });
  await t.eventually(async () => !(await saveButton(page).isDisabled()), "the photo is ready to save");
  await t.visible(tools.getByRole("link", { name: "All photos" }), "a photo list's bar links to All photos");
  await saveEdits(t, page);
  t.check(listItems("shots")[0]?.image.startsWith("/n-admin/media/"), "the first photo is saved");
});

scenario("edit site: Spacebar inserts spaces inside button, summary, and pages with Space keydown handlers", async (t) => {
  const page = await t.page();
  await t.go(page, "/n-admin/edit");
  await ready(t, page);

  await mark(page);
  const frame = page.frames().find((one) => one !== page.mainFrame());
  await frame.goto(`${t.origin}/controls`);
  await ready(t, page);

  // Editable <button>: Spacebar must insert a space rather than activating the button.
  await typeInto(page, site(page).locator("button[data-cms-text=tagline]"), "A Space");
  t.equal(await site(page).locator("button[data-cms-text=tagline]").textContent(), "A Space", "Spacebar inserts a space in an editable button");

  // Editable field inside <summary>: clicking and pressing Spacebar must edit text without toggling <details>.
  await typeInto(page, site(page).locator("summary [data-cms-text=intro]"), "A Space");
  t.equal(await site(page).locator("summary [data-cms-text=intro]").textContent(), "A Space", "Spacebar inserts a space inside a summary");
  t.equal(await site(page).locator("#copy").evaluate((el) => el.open), false, "editing inside summary does not toggle details");

  // Site-level window keydown listener calling preventDefault() on Space must not block inline typing.
  await typeInto(page, site(page).locator("[data-cms-item='team.0'] [data-cms=name]"), "A Space");
  t.equal(await site(page).locator("[data-cms-item='team.0'] [data-cms=name]").textContent(), "A Space", "Spacebar inserts a space despite a site keydown handler");
  t.equal(await frame.evaluate(() => window.__spaceBlocked), 0, "typing in an editable field does not bubble to site keydown handlers");

  await saveEdits(t, page);
  t.equal(allTexts().tagline, "A Space", "edited button text is saved");
  t.equal(allTexts().intro, "A Space", "edited summary text is saved");
  t.equal(listItems("team")[0].name, "A Space", "edited item text is saved");
});

scenario("edit site: uppercase CSS, the site's click and capture key handlers, and one-line fields", async (t) => {
  const page = await t.page();
  await t.go(page, "/n-admin/edit");
  await ready(t, page);

  await mark(page);
  const frame = page.frames().find((one) => one !== page.mainFrame());
  await frame.goto(`${t.origin}/quirks`);
  await ready(t, page);

  // Clicking an editable <button> focuses its words; the site's own onclick never runs.
  const button = site(page).locator("button[data-cms-text=tagline]");
  await button.click({ force: true });
  t.equal(await frame.evaluate(() => window.__clicked), 0, "clicking an editable button does not run its onclick");
  t.check(await button.evaluate((el) => el.ownerDocument.activeElement === el), "the click focuses the button's words");

  // A capture-phase window handler cancels Space first, and the space still goes in.
  await typeInto(page, button, "Start Here");
  t.equal(await button.textContent(), "Start Here", "Spacebar inserts a space despite a capture-phase handler");
  t.check(await frame.evaluate(() => window.__spaceCaptured) > 0, "the site's capture handler did see and cancel Space");
  t.equal(await button.evaluate((el) => el.innerText), "START HERE", "the page draws it uppercase");
  t.equal(await frame.evaluate(() => window.__clicked), 0, "typing in an editable button does not run its onclick");

  // A one-line field takes no new lines: not from Enter, a line-break command or a pasted block.
  const name = site(page).locator("[data-cms-item='team.0'] [data-cms=name]");
  await typeInto(page, name, "One");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Shift+Enter");
  const refused = await name.evaluate((el) => {
    const breaks = ["insertLineBreak", "insertParagraph"].map((inputType) => {
      const event = new InputEvent("beforeinput", { inputType, bubbles: true, cancelable: true });
      el.dispatchEvent(event);
      return event.defaultPrevented;
    });
    const selection = el.ownerDocument.getSelection();
    selection.selectAllChildren(el);
    selection.collapseToEnd();
    const paste = new InputEvent("beforeinput", { inputType: "insertText", data: "\nTwo\r\n  Three", bubbles: true, cancelable: true });
    el.dispatchEvent(paste);
    return [...breaks, paste.defaultPrevented];
  });
  t.equal(refused.join(","), "true,true,true", "line-break input and multi-line text are refused");
  t.equal(await name.textContent(), "One Two Three", "pasted lines join with spaces");
  t.equal(await name.evaluate((el) => el.querySelectorAll("br, div, p").length), 0, "Enter adds no line to a one-line field");

  // A multi-line field keeps its lines.
  const intro = site(page).locator("p[data-cms-text=intro]");
  await typeInto(page, intro, "Line one");
  await page.keyboard.press("Enter");
  await page.keyboard.type("Line two");

  await saveEdits(t, page);
  t.equal(allTexts().tagline, "Start Here", "the saved text keeps its own casing, not the CSS uppercase");
  t.equal(listItems("team")[0].name, "One Two Three", "a one-line field saves one line");
  t.equal(allTexts().intro, "Line one\nLine two", "a multi-line field saves its lines");
});
