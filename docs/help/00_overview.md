# Help Overview

Resizable tables initially fit their headers and contents. Scroll horizontally to reach further columns. Drag the right edge of a column header to set a custom width. PBGui remembers the width for that table in this browser. Double-click the edge or press Enter on the separator to fit the header and visible contents. With the separator focused, use Left or Right for 10 pixels, Shift with an arrow for one pixel, or Home to reset.

The separate **Guide** window shows a visible error alert if its topic list or content cannot be loaded, and logs the error in the browser console. A successful topic selection or reopening Guide replaces the error with current documentation. Superseded requests do not replace newer content or raise stale errors. **Information → Help** remains the full-page documentation entry.

Help keeps the latest selected topic and language when requests finish out of order; older content and search results are ignored.

This is the central Help page for PBGui. It contains general documentation and tutorials that are shared across multiple pages, such as Strategy Explorer (incl. Movie Builder) and Pareto Explorer.

- Use the **Contents** list to choose specific topics.
- Languages supported: EN / DE

Select the **PBGUI** icon at the top left to return to **Welcome**. On narrow screens, the icon stays visible while the page label is hidden.

The top navigation works like an application menu: click a menu to open it, then move the mouse across the other menu headings to switch directly. Clicking outside closes the menu. On touch screens, tap each menu heading to open or close it.

If a click starts a slow request, **Loading…** appears near the top of the page. You can keep using the page while the request runs. When opening configs, the most recent choice takes precedence.

The top navigation's **Notification log** bell opens the nonmodal **Notifications** panel. Close it with **Escape**, its close button, or the bell; outside clicks leave it open. Escape returns focus to the bell and stops the panel's log stream. If a Confirm action, VPSMonitor alerts, About, or Guide window is above the panel, close that window first. Escape also cancels an opening that is still loading. Finishing a delayed opening preserves focus in a newer dialog or page input. Shared confirmation/prompt dialogs consume their own Escape without closing the panel underneath.

Help content is sanitized before display. Links and images accept only HTTP(S) URLs, and search highlights are built as text nodes rather than executable HTML. The Help page and overlay retain the configured ASGI mount prefix for local assets and API requests.

On pages with a sidebar, drag its right edge to set the width. PBGui saves one sidebar width in this browser and restores it across pages and refreshes. The focused resize handle also supports Left/Right arrow keys and Home/End. Narrow screens use a full-width stacked sidebar with independently scrollable navigation and content.


All page sidebars use the same spacing and controls: 8 px outer padding, 4 px gaps, 13 px button text, and buttons at least 32 px high with 6 px corners. Long labels wrap instead of being cut off. The active destination or selected account has a blue highlight. Action colors remain meaningful: save/create (teal), information (blue), warning (amber), success (green), and destructive actions (red). Long action lists scroll within the sidebar.

The standalone Help page uses the shared resizable sidebar for language selection, topic filtering and the topic list. Documentation fills the main area; topic search and All topics search remain available above it. Selected topic, language, topic filter, search text and search mode are restored from the page URL after reload. The Guide overlay on other pages remains separate.

The EN/DE language buttons use the compact shared button row and remain side by side even at the minimum sidebar width.

Open application pages from the navigation menus. Direct links to HTML templates under `/app/` return HTTP 404; the standalone Help and Jobs Monitor pages remain available. Help also supports the notification log using the same application mount prefix.
