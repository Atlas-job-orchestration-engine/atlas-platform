/* Render the onboarding Markdown using DOM text nodes and safe HTTP(S) links. */
(() => {
  const node = (tag, content) => {
    const element = document.createElement(tag);
    if (content !== undefined) element.textContent = content;
    return element;
  };

  function inline(parent, text) {
    const tokens = /(`[^`\n]+`|\*\*[^*\n]+\*\*|\[[^\]\n]+\]\([^\s)]+\))/g;
    let previous = 0;
    for (const match of text.matchAll(tokens)) {
      parent.append(document.createTextNode(text.slice(previous, match.index)));
      const value = match[0];
      if (value.startsWith("`")) parent.append(node("code", value.slice(1, -1)));
      else if (value.startsWith("**")) parent.append(node("strong", value.slice(2, -2)));
      else {
        const [, title, href] = /^\[([^\]]+)\]\(([^)]+)\)$/.exec(value);
        try {
          const url = new URL(href, location.origin);
          if (!["http:", "https:"].includes(url.protocol)) throw Error("Invalid link");
          const anchor = node("a", title);
          anchor.href = url.href;
          if (url.origin !== location.origin) {
            anchor.target = "_blank";
            anchor.rel = "noopener noreferrer";
          }
          parent.append(anchor);
        } catch {
          parent.append(document.createTextNode(title));
        }
      }
      previous = match.index + value.length;
    }
    parent.append(document.createTextNode(text.slice(previous)));
  }

  function headingId(title) {
    return "guide-" + title.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
  }

  function tableCells(row) {
    return row.trim().replace(/^\||\|$/g, "").split("|").map(cell => cell.trim());
  }

  function codeBlock(language, content, copyText) {
    const panel = node("div");
    panel.className = "code-panel";
    const bar = node("div");
    bar.className = "code-toolbar";
    bar.append(node("span", language ? language.toUpperCase() : "Code"));
    const copy = node("button", "Copy");
    copy.type = "button";
    copy.className = "code-button";
    copy.onclick = () => copyText(content);
    bar.append(copy);
    const pre = node("pre", content);
    pre.tabIndex = 0;
    panel.append(bar, pre);
    return panel;
  }

  function render(markdown, target, toc, copyText) {
    target.replaceChildren();
    toc.replaceChildren();
    const lines = markdown.replace(/\r\n/g, "\n").split("\n");
    let i = 0;
    while (i < lines.length) {
      const line = lines[i].trim();
      if (!line) { i++; continue; }
      if (line.startsWith("```")) {
        const language = line.slice(3);
        const content = [];
        i++;
        while (i < lines.length && !lines[i].trim().startsWith("```")) content.push(lines[i++]);
        target.append(codeBlock(language, content.join("\n"), copyText));
        i++;
        continue;
      }
      const heading = /^(#{1,3})\s+(.+)$/.exec(line);
      if (heading) {
        const level = heading[1].length;
        const title = heading[2];
        const section = node("h" + level);
        section.id = headingId(title);
        inline(section, title);
        target.append(section);
        if (level > 1) {
          const link = node("a", title);
          link.href = "#" + section.id;
          if (level === 3) link.className = "subheading";
          toc.append(link);
        }
        i++;
        continue;
      }
      if (line.startsWith("|") && /^\|[\s:|-]+\|$/.test((lines[i + 1] || "").trim())) {
        const wrapper = node("div");
        wrapper.className = "guide-table";
        const table = node("table");
        const head = node("thead");
        const headerRow = node("tr");
        tableCells(line).forEach(value => {
          const cell = node("th");
          cell.scope = "col";
          inline(cell, value);
          headerRow.append(cell);
        });
        head.append(headerRow);
        const body = node("tbody");
        i += 2;
        while (i < lines.length && lines[i].trim().startsWith("|")) {
          const row = node("tr");
          tableCells(lines[i++]).forEach(value => {
            const cell = node("td");
            inline(cell, value);
            row.append(cell);
          });
          body.append(row);
        }
        table.append(head, body);
        wrapper.append(table);
        target.append(wrapper);
        continue;
      }
      const bullet = /^(\d+\.|[-*])\s+(.+)$/.exec(line);
      if (bullet) {
        const ordered = /\d/.test(bullet[1]);
        const list = node(ordered ? "ol" : "ul");
        while (i < lines.length) {
          const item = /^(\d+\.|[-*])\s+(.+)$/.exec(lines[i].trim());
          if (!item || /\d/.test(item[1]) !== ordered) break;
          const entry = node("li");
          inline(entry, item[2]);
          list.append(entry);
          i++;
        }
        target.append(list);
        continue;
      }
      const paragraph = [line];
      i++;
      while (i < lines.length && lines[i].trim() && !/^(?:#|`{3}|\||\d+\.\s|[-*]\s)/.test(lines[i].trim())) {
        paragraph.push(lines[i++].trim());
      }
      const element = node("p");
      inline(element, paragraph.join(" "));
      target.append(element);
    }
  }

  window.atlasGuide = { render };
})();
