# Product Illustration Automation Project

## Project Overview

- Sharing recent progress on the product illustration automation project
- Audience is familiar with:
  - illustration PDFs
  - Excel illustration tool
  - validation process
  - business review needs

## Business Request

- Product Management asked for help making illustration validation more efficient
- Current manual process:
  - review illustration PDF
  - identify input assumptions
  - enter inputs into Excel illustration tool
  - run the calculation
  - compare tool output back to PDF results
- This process is important, but:
  - time-consuming
  - repetitive
  - difficult to investigate when results differ

## Project Goal

- Build an automated workflow to support validation
- Reduce manual setup and comparison effort
- Improve traceability across each validation run
- Help reviewers focus on cases that need investigation

## Overall Process

- Extract key information from illustration PDFs:
  - profile information
  - income details
  - strategy information
  - scenario output tables
- Populate the Excel illustration workbook:
  - create one workbook per test case
  - write extracted inputs into the workbook
- Recalculate through Excel:
  - open workbook
  - switch scenarios
  - run calculation
  - capture Report tab outputs
- Compare tool-calculated outputs against PDF-derived values:
  - generate comparison report
  - generate error report
  - save run log and supporting files

## Today's Demo

- Not showing the three separate demo steps
- Showing the integrated run
- Integrated run covers:
  - PDF extraction
  - workbook creation
  - Excel recalculation
  - output capture
  - comparison reporting

## Challenge 1: PDF Extraction

- Question: If a PDF looks clean to us, does that mean Python can read it cleanly?
- Reality: Not always
- PDFs are designed for presentation, not structured data extraction
- Challenges:
  - labels can vary across cases
  - tables may be extracted in unexpected order
  - strategy names may wrap across multiple lines
  - values may appear as dollars, percentages, blanks, or dashes
  - multiple scenarios need to be identified correctly
- What I built:
  - PDF text normalization
  - separate parsing for profile, income, strategy, and scenario sections
  - consistent JSON output structure
  - drop report for unsupported products or failed extractions

## Challenge 2: Excel Workbook Automation

- Question: If we can write values into Excel cells, does that mean the workbook is ready to validate?
- Reality: Not quite
- Illustration tool is more than a flat spreadsheet
- Challenges:
  - named ranges
  - formulas
  - scenario selections
  - product-specific strategy rows
  - Excel calculation engine dependency
- What I built:
  - mapping from extracted PDF data to workbook inputs
  - one populated workbook per test case
  - strategy allocation and rate handling
  - Excel automation to open, switch scenarios, recalculate, and save
  - Report tab output capture during recalculation

## Challenge 3: Output Comparison

- Question: If the numbers do not match, does that automatically mean the illustration tool is wrong?
- Reality: Not necessarily
- Differences can come from:
  - PDF extraction issue
  - input mapping issue
  - workbook calculation behavior
  - rounding or formatting
  - business assumption differences
- What I built:
  - value normalization before comparison
  - handling for dollars, percentages, blanks, and dashes
  - tolerances for rates and dollar values
  - comparison by test case, scenario, column, and row
  - check report to guide investigation

## Integrated Run Outputs

- Extracted structured data
- Populated Excel workbooks
- Captured tool outputs
- Comparison report
- Error report
- Run log
- Supporting files saved in one run folder for traceability

## Key Takeaway

- This project turns a manual validation process into a repeatable automation workflow
- It does not replace business review
- It reduces manual setup and comparison effort
- It improves traceability
- It helps the team focus review time on the cases that need attention

## Next Steps

- Expand PDF parsing coverage
- Refine product and strategy mappings
- Use comparison results to prioritize future enhancements
