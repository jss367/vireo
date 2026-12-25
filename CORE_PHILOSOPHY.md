# Vireo — Core Philosophy

The goal of Vireo is to give photographers more time out there with their wildlife and less time in front of their computer. This document describes some of the philosophy behind Vireo, which is helpful for understanding it and is helpful for me in thinking about what design decisions to make. 

## Your work belongs to you

Vireo is a lens on top of your files, not a vault around them. You should be able to recover your work and take it with you. Use open standards wherever possible. When Vireo needs its own format, document it and provide a way to export the work.

Be clear about what lives where. Today, XMP sidecars alone can't restore everything. A [complete backup](docs/backup-and-restore.md) also needs the originals, the catalog, and the files Vireo manages, including masks used in edits.

## Protect the irreplaceable

A photograph may be the only record of an encounter. Preserve originals, verify transfers before offering to erase a card, and keep edits reversible. If a job stops halfway through, make it clear which files are safe and how to resume.

## Respect the photographer's judgment

AI suggests, humans decide. A soft frame might be the only one that caught a rare behavior. Explain why Vireo recommends a keeper, distinguish predictions from confirmed identifications, and let a species remain unknown. A photographer's correction should survive the next run.

## Let the user control the pipeline

Let photographers choose which steps to run and on which photos. Before a run, show what will change and what will be skipped under the current settings. Make it easy to inspect results, stop a job, and undo its changes.

## Show the user what's happening

Progress should answer real questions. How many files have been verified? Which photo is being classified? If something fails, explain what happened, what was affected, and what to do next. Keep the logs and full traceback available for a closer look.

## Work with the ecosystem

Fit into the workflow photographers already use. Read metadata from Lightroom, sync ratings and keywords through XMP, work with photos on network storage, and connect species identifications to iNaturalist.

## Local first, private by default

Keep the core workflow usable offline once models are installed. Run analysis locally. Before sharing a photo, show what will leave the computer and let the photographer withhold sensitive details such as the location of a nest.

## Respect the photographer's time

Prioritize responsiveness over speed. A job can run overnight, but a button should respond immediately. Keep browsing and editing available while jobs run. Let photographers apply a decision across a burst and review the exceptions individually.

## Design for scale

Design for libraries of tens of millions of images. A photographer should be able to find yesterday's shoot and start reviewing it while Vireo is still indexing years of work on a network drive.

Let photographers work with a whole folder, burst, or selection. Use pages, batches, or background jobs to manage the work without making people split it themselves. If a technical constraint prevents completion, explain what was covered and how to continue.
