/* Vessi Documentation Site — Vanilla JS enhancements.
 * Core documentation reading and navigation work cleanly without JS.
 */
(function () {
  "use strict";

  var rootPrefix = document.documentElement.getAttribute("data-root") || ".";

  /* ------------------------------------------------------------
   * Theme toggle (persisted in localStorage, respects OS pref)
   * ------------------------------------------------------------ */
  var themeBtn = document.getElementById("theme-toggle");
  function setTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    try {
      localStorage.setItem("vessi-docs-theme", theme);
    } catch (_) {}
    if (themeBtn) {
      themeBtn.setAttribute(
        "aria-label",
        theme === "dark" ? "Switch to light theme" : "Switch to dark theme"
      );
      themeBtn.setAttribute(
        "title",
        theme === "dark" ? "Switch to light theme" : "Switch to dark theme"
      );
    }
  }
  if (themeBtn) {
    var current = document.documentElement.getAttribute("data-theme") || "light";
    setTheme(current);
    themeBtn.addEventListener("click", function () {
      var next =
        document.documentElement.getAttribute("data-theme") === "dark"
          ? "light"
          : "dark";
      setTheme(next);
    });
  }

  /* ------------------------------------------------------------
   * Mobile sidebar drawer
   * ------------------------------------------------------------ */
  var menuBtn = document.getElementById("mobile-menu-btn");
  var sidebar = document.getElementById("site-sidebar");
  var backdrop = document.getElementById("sidebar-backdrop");

  function closeSidebar() {
    if (!sidebar || !backdrop || !menuBtn) return;
    sidebar.classList.remove("open");
    backdrop.classList.remove("open");
    menuBtn.setAttribute("aria-expanded", "false");
  }

  function toggleSidebar() {
    if (!sidebar || !backdrop || !menuBtn) return;
    var open = sidebar.classList.toggle("open");
    backdrop.classList.toggle("open", open);
    menuBtn.setAttribute("aria-expanded", open ? "true" : "false");
  }

  if (menuBtn) {
    menuBtn.addEventListener("click", toggleSidebar);
  }
  if (backdrop) {
    backdrop.addEventListener("click", closeSidebar);
  }

  /* ------------------------------------------------------------
   * Copy-to-clipboard buttons on code blocks
   * ------------------------------------------------------------ */
  function fallbackCopy(text) {
    var ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
    } catch (_) {}
    document.body.removeChild(ta);
  }

  var copyButtons = document.querySelectorAll(".copy-btn");
  for (var i = 0; i < copyButtons.length; i++) {
    copyButtons[i].addEventListener("click", function (ev) {
      var btn = ev.currentTarget;
      var block = btn.closest(".code-block");
      if (!block) return;
      var codeEl = block.querySelector("pre code");
      if (!codeEl) return;
      var raw = codeEl.textContent || "";

      function markCopied() {
        var orig = btn.getAttribute("data-label") || "Copy";
        btn.textContent = "Copied!";
        btn.classList.add("copied");
        setTimeout(function () {
          btn.textContent = orig;
          btn.classList.remove("copied");
        }, 1600);
      }

      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(raw).then(markCopied, function () {
          fallbackCopy(raw);
          markCopied();
        });
      } else {
        fallbackCopy(raw);
        markCopied();
      }
    });
  }

  /* ------------------------------------------------------------
   * Right-hand TOC scroll-spy
   * ------------------------------------------------------------ */
  var tocLinks = document.querySelectorAll(".toc-panel a[href^='#']");
  if (tocLinks.length > 0 && "IntersectionObserver" in window) {
    var linkById = {};
    var headings = [];
    for (var j = 0; j < tocLinks.length; j++) {
      var id = tocLinks[j].getAttribute("href").slice(1);
      var target = document.getElementById(id);
      if (target) {
        linkById[id] = tocLinks[j];
        headings.push(target);
      }
    }

    var activeId = headings.length ? headings[0].id : null;
    function setActive(newId) {
      if (!newId || !linkById[newId]) return;
      for (var k = 0; k < tocLinks.length; k++) {
        tocLinks[k].classList.remove("active");
      }
      linkById[newId].classList.add("active");
    }
    setActive(activeId);

    var observer = new IntersectionObserver(
      function (entries) {
        var visible = entries
          .filter(function (e) {
            return e.isIntersecting;
          })
          .sort(function (a, b) {
            return a.boundingClientRect.top - b.boundingClientRect.top;
          });
        if (visible.length > 0) {
          setActive(visible[0].target.id);
        }
      },
      { rootMargin: "-72px 0px -65% 0px", threshold: 0 }
    );
    for (var h = 0; h < headings.length; h++) {
      observer.observe(headings[h]);
    }
  }

  /* ------------------------------------------------------------
   * Client-side instant search modal
   * ------------------------------------------------------------ */
  var searchTrigger = document.getElementById("search-trigger");
  var searchModal = document.getElementById("search-modal");
  var searchInput = document.getElementById("search-input");
  var searchClose = document.getElementById("search-close");
  var searchResults = document.getElementById("search-results");
  var selectedIdx = 0;
  var lastItems = [];

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function highlight(text, terms) {
    var safe = escapeHtml(text);
    for (var t = 0; t < terms.length; t++) {
      var term = terms[t].replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      if (!term) continue;
      var re = new RegExp("(" + term + ")", "ig");
      safe = safe.replace(re, "<mark>$1</mark>");
    }
    return safe;
  }

  function resolveUrl(relPath) {
    var clean = relPath.replace(/^\.\//, "");
    return rootPrefix + "/" + clean;
  }

  function scoreEntry(entry, terms) {
    var title = (entry.title || "").toLowerCase();
    var section = (entry.section || "").toLowerCase();
    var cat = (entry.category || "").toLowerCase();
    var keywords = (entry.keywords || "").toLowerCase();
    var text = (entry.text || "").toLowerCase();
    var score = 0;

    for (var t = 0; t < terms.length; t++) {
      var q = terms[t];
      if (!q) continue;
      var matched = false;
      if (section === q) {
        score += 30;
        matched = true;
      } else if (section.indexOf(q) !== -1) {
        score += 18;
        matched = true;
      }
      if (title.indexOf(q) !== -1) {
        score += 14;
        matched = true;
      }
      if (keywords.indexOf(q) !== -1) {
        score += 10;
        matched = true;
      }
      if (cat.indexOf(q) !== -1) {
        score += 5;
        matched = true;
      }
      if (text.indexOf(q) !== -1) {
        score += 4;
        matched = true;
      }
      if (!matched) {
        return 0;
      }
    }
    return score;
  }

  function renderResults(query) {
    if (!searchResults) return;
    var index = window.VESSI_SEARCH_INDEX || [];
    var trimmed = (query || "").trim();
    var terms = trimmed
      .toLowerCase()
      .split(/\s+/)
      .filter(Boolean);

    if (terms.length === 0) {
      // Show top-level entry points when empty
      lastItems = index.filter(function (e) {
        return e.isPage;
      });
    } else {
      lastItems = index
        .map(function (entry) {
          return { entry: entry, score: scoreEntry(entry, terms) };
        })
        .filter(function (pair) {
          return pair.score > 0;
        })
        .sort(function (a, b) {
          return b.score - a.score;
        })
        .slice(0, 18)
        .map(function (pair) {
          return pair.entry;
        });
    }

    selectedIdx = 0;
    if (lastItems.length === 0) {
      searchResults.innerHTML =
        '<li class="search-empty">No matching documentation sections for &ldquo;' +
        escapeHtml(trimmed) +
        "&rdquo;.</li>";
      return;
    }

    var html = "";
    for (var m = 0; m < lastItems.length; m++) {
      var item = lastItems[m];
      var href = resolveUrl(item.url);
      var headingText = item.section ? item.title + " › " + item.section : item.title;
      var snippet = item.text || "";
      if (snippet.length > 150) {
        snippet = snippet.slice(0, 147) + "...";
      }
      var selClass = m === 0 ? " selected" : "";
      var metaParts = [escapeHtml(item.category || "Docs")];
      if (item.branch) {
        metaParts.push('<span class="nav-tag">' + escapeHtml(item.branch) + "</span>");
      }
      html +=
        '<li class="search-result-item' +
        selClass +
        '" data-index="' +
        m +
        '">' +
        '<a href="' +
        escapeHtml(href) +
        '">' +
        '<div class="search-result-meta">' +
        metaParts.join(" ") +
        "</div>" +
        '<div class="search-result-title">' +
        highlight(headingText, terms) +
        "</div>" +
        (snippet
          ? '<div class="search-result-snippet">' +
            highlight(snippet, terms) +
            "</div>"
          : "") +
        "</a></li>";
    }
    searchResults.innerHTML = html;
  }

  function updateSelected(idx) {
    if (!searchResults) return;
    var nodes = searchResults.querySelectorAll(".search-result-item");
    if (nodes.length === 0) return;
    selectedIdx = (idx + nodes.length) % nodes.length;
    for (var n = 0; n < nodes.length; n++) {
      nodes[n].classList.toggle("selected", n === selectedIdx);
    }
    nodes[selectedIdx].scrollIntoView({ block: "nearest" });
  }

  function openSearch() {
    if (!searchModal || !searchInput) return;
    searchModal.classList.add("open");
    renderResults(searchInput.value);
    setTimeout(function () {
      searchInput.focus();
      searchInput.select();
    }, 10);
  }

  function closeSearch() {
    if (!searchModal) return;
    searchModal.classList.remove("open");
  }

  if (searchTrigger) {
    searchTrigger.addEventListener("click", openSearch);
  }
  if (searchClose) {
    searchClose.addEventListener("click", closeSearch);
  }
  if (searchModal) {
    searchModal.addEventListener("click", function (ev) {
      if (ev.target === searchModal) closeSearch();
    });
  }
  if (searchInput) {
    searchInput.addEventListener("input", function () {
      renderResults(searchInput.value);
    });
    searchInput.addEventListener("keydown", function (ev) {
      if (ev.key === "ArrowDown") {
        ev.preventDefault();
        updateSelected(selectedIdx + 1);
      } else if (ev.key === "ArrowUp") {
        ev.preventDefault();
        updateSelected(selectedIdx - 1);
      } else if (ev.key === "Enter") {
        var sel = searchResults.querySelector(".search-result-item.selected a");
        if (sel) {
          ev.preventDefault();
          closeSearch();
          window.location.href = sel.getAttribute("href");
        }
      }
    });
  }

  document.addEventListener("keydown", function (ev) {
    var tag = (ev.target && ev.target.tagName) || "";
    var inInput = tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
    if ((ev.ctrlKey || ev.metaKey) && ev.key.toLowerCase() === "k") {
      ev.preventDefault();
      openSearch();
    } else if (!inInput && ev.key === "/") {
      ev.preventDefault();
      openSearch();
    } else if (ev.key === "Escape") {
      closeSearch();
      closeSidebar();
    }
  });
})();
