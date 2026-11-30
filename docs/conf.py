"""Sphinx configuration for the P2P File Sharing API reference."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

project = "P2P File Sharing"
copyright = "2026, CSCI 651 Project"
author = "Eric McKay"
root_doc = "index"

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.viewcode",
    "sphinx_simplepdf",
]

autodoc_default_options = {
    "members": True,
    "member-order": "bysource",
    "show-inheritance": True,
}
autodoc_typehints = "description"
autodoc_preserve_defaults = True

templates_path = ["_templates"]
exclude_patterns = ["_build"]
html_theme = "alabaster"
