Argonaute-containing Vesicles Shuttle Small RNAs in Zea mays pollen
================
Johan Zicola
2026-12-07 08:42:07

- [Software dependencies](#software-dependencies)
- [PATH HPC](#path-hpc)
- [R libraries](#r-libraries)
- [Data availability](#data-availability)
- [Softwares](#softwares)
- [sRNA analysis](#srna-analysis)
  - [Library structure](#library-structure)
  - [Trimming](#trimming)
  - [Format data](#format-data)
  - [Merge data](#merge-data)
  - [Mapping without mismatch](#mapping-without-mismatch)
  - [Import read count in R](#import-read-count-in-r)
    - [PCA small RNA expression (Fig.
      4A)](#pca-small-rna-expression-fig-4a)
    - [Vesicle fractions only (Fig. 4B)](#vesicle-fractions-only-fig-4b)
  - [Reads per million analysis](#reads-per-million-analysis)
    - [sRNA expression overview (Fig.
      4C)](#srna-expression-overview-fig-4c)
    - [Vesicles only](#vesicles-only)
    - [Sequence diversity](#sequence-diversity)
  - [5’ end nucleotide frequency](#5-end-nucleotide-frequency)
  - [3’ non-templated nucleotide](#3-non-templated-nucleotide)
    - [Script to identify 3’ non-templated
      ends](#script-to-identify-3-non-templated-ends)
    - [Mapping with two mismatches
      allowed](#mapping-with-two-mismatches-allowed)
    - [Summary 3’ end non-templated
      sRNAs](#summary-3-end-non-templated-srnas)
    - [Plotting 3’ nucleotide
      frequency](#plotting-3-nucleotide-frequency)
  - [UNITAS analysis all sRNAs](#unitas-analysis-all-srnas)
    - [Install software](#install-software)
    - [Get TE annotation](#get-te-annotation)
    - [Run Unitas](#run-unitas)
    - [R plotting](#r-plotting)
  - [tRF analysis](#trf-analysis)
    - [Type of tRFs based on UNITAS](#type-of-trfs-based-on-unitas)
    - [Type of tRNA codons](#type-of-trna-codons)
    - [RPM for all codons (Supp. figure
      2B)](#rpm-for-all-codons-supp-figure-2b)
    - [RPM tRF per codon (Fig. 5D)](#rpm-trf-per-codon-fig-5d)
    - [RPM tRF per size (Supp. figure
      2A)](#rpm-trf-per-size-supp-figure-2a)
  - [rRF analysis](#rrf-analysis)
    - [rRFs mapping to the 45S (Fig.
      5E)](#rrfs-mapping-to-the-45s-fig-5e)
    - [sRNA mapping to the 5S (Supplementary Figure
      3)](#srna-mapping-to-the-5s-supplementary-figure-3)
    - [tRF/rRF list use for filtering](#trfrrf-list-use-for-filtering)
- [Genes analysis](#genes-analysis)
  - [Extract exons and introns](#extract-exons-and-introns)
  - [Mapping](#mapping)
  - [R import](#r-import)
  - [Sequence diversity](#sequence-diversity-1)
    - [Exons](#exons)
    - [Introns](#introns)
  - [Abundance](#abundance)
    - [Exons](#exons-1)
    - [Introns](#introns-1)
  - [Nucleotide composition](#nucleotide-composition)
  - [Types of genes mapped](#types-of-genes-mapped)
    - [GO enrichment analysis](#go-enrichment-analysis)
- [miRNA analysis](#mirna-analysis)
  - [Expression levels](#expression-levels)
- [Pollen degradome analysis](#pollen-degradome-analysis)
  - [library structure](#library-structure-1)
  - [Trimming](#trimming-1)
  - [Cleaveland analysis](#cleaveland-analysis)
    - [Understand p-value calculation](#understand-p-value-calculation)
  - [HPC implementation](#hpc-implementation)
  - [Analysis miRNAs](#analysis-mirnas)
    - [Targets of miR166](#targets-of-mir166)
    - [Targets of miR168](#targets-of-mir168)
    - [Targets of miR156](#targets-of-mir156)
    - [Targets of miR159](#targets-of-mir159)
    - [Targets of miR396](#targets-of-mir396)
    - [Summary table miRNAs](#summary-table-mirnas)
  - [Analysis 5p-tRFs](#analysis-5p-trfs)
    - [Retrieve 5p-rRFs](#retrieve-5p-rrfs)
    - [GSTAr alignment](#gstar-alignment)
    - [Degradome density file](#degradome-density-file)
    - [Merge GSTAr output](#merge-gstar-output)
    - [Cleaveland run](#cleaveland-run)
    - [Import in R](#import-in-r)
    - [19-nt 5p-rRFs](#19-nt-5p-rrfs)
    - [Plot RPM per tissue - 5p-tRFs with cleaveland
      hits](#plot-rpm-per-tissue---5p-trfs-with-cleaveland-hits)
    - [Plot RPM per tissue and size - 5p-tRFs with cleaveland
      hits](#plot-rpm-per-tissue-and-size---5p-trfs-with-cleaveland-hits)
    - [Plot RPM per tissue - all
      5p-tRFs](#plot-rpm-per-tissue---all-5p-trfs)
    - [Plot RPM per tissue and size - all
      5p-tRFs](#plot-rpm-per-tissue-and-size---all-5p-trfs)
    - [RPM for all codons -
      cleaveland](#rpm-for-all-codons---cleaveland)
    - [RPM for all codons - all](#rpm-for-all-codons---all)
    - [19-nt all](#19-nt-all)
  - [Analysis 3p-tRFs](#analysis-3p-trfs)
    - [Retrieve 3p-rRFs](#retrieve-3p-rrfs)
    - [GSTAr alignment](#gstar-alignment-1)
    - [Merge GSTAr output](#merge-gstar-output-1)
    - [Cleaveland run](#cleaveland-run-1)
    - [Import in R](#import-in-r-1)
    - [Plot RPM per tissue - 3p-tRFs with cleaveland
      hits](#plot-rpm-per-tissue---3p-trfs-with-cleaveland-hits)
    - [Plot RPM per tissue and size - 3p-tRFs with cleaveland
      hits](#plot-rpm-per-tissue-and-size---3p-trfs-with-cleaveland-hits)
    - [RPM for all codons -
      cleaveland](#rpm-for-all-codons---cleaveland-1)
    - [RPM for all codons - all](#rpm-for-all-codons---all-1)
- [DNA methylation analysis](#dna-methylation-analysis)
  - [Data PBAT sperm cell Scholten](#data-pbat-sperm-cell-scholten)
    - [Download data](#download-data)
    - [Trimming](#trimming-2)
    - [Install cgmaptools](#install-cgmaptools)
    - [Install BSseeker2](#install-bsseeker2)
    - [BSseeker2 index building](#bsseeker2-index-building)
    - [PBAT data handling](#pbat-data-handling)
    - [Split fastq files](#split-fastq-files)
    - [Reverse complement R1](#reverse-complement-r1)
    - [Align R1](#align-r1)
    - [Align R2](#align-r2)
    - [Summary mappability](#summary-mappability)
    - [Merge alignment](#merge-alignment)
    - [Methylation call](#methylation-call)
    - [Conversion efficiency](#conversion-efficiency)
    - [Map to plastid](#map-to-plastid)
  - [Data EM-seq Gent 2022](#data-em-seq-gent-2022)
    - [Download data](#download-data-1)
    - [Trimming](#trimming-3)
    - [Quality control](#quality-control)
    - [Mapping](#mapping-1)
    - [Methylation call
      bs_seeker2-call_methylation.py](#methylation-call-bs_seeker2-call_methylationpy)
  - [Conversion efficiency](#conversion-efficiency-1)
    - [Map to plastid](#map-to-plastid-1)
  - [Data EM-seq Zeng 2024](#data-em-seq-zeng-2024)
    - [Download data](#download-data-2)
    - [Quality control](#quality-control-1)
    - [Trimming](#trimming-4)
    - [Mapping bs_seeker2-align.py](#mapping-bs_seeker2-alignpy)
    - [Merge and sort bam files](#merge-and-sort-bam-files)
    - [Methylation call
      bs_seeker2-call_methylation.py](#methylation-call-bs_seeker2-call_methylationpy-1)
  - [Conversion efficiency](#conversion-efficiency-2)
    - [Map to plastid](#map-to-plastid-2)
  - [Summary DNA methylation data all
    projects](#summary-dna-methylation-data-all-projects)
  - [Methylation at genes mapped by sRNAs that are in vesicle-SC
    intersect vs these that are not in the
    intersect](#methylation-at-genes-mapped-by-srnas-that-are-in-vesicle-sc-intersect-vs-these-that-are-not-in-the-intersect)
    - [Expression levels of intersect and non-intersect
      sRNAs](#expression-levels-of-intersect-and-non-intersect-srnas)
    - [Mapping](#mapping-2)
    - [Intersect genes (4118 genes)](#intersect-genes-4118-genes)
    - [Intersect only genes (33)](#intersect-only-genes-33)
    - [Not intersect genes (16901)](#not-intersect-genes-16901)
    - [Not intersect genes only
      (12816)](#not-intersect-genes-only-12816)
    - [Overlap](#overlap)
    - [Methylation difference at gene
      body](#methylation-difference-at-gene-body)
    - [Test for differential methylation at
      PC-genes](#test-for-differential-methylation-at-pc-genes)
    - [Import cgmaptools files](#import-cgmaptools-files)
- [MPG analysis](#mpg-analysis)
  - [MPG identification](#mpg-identification)
    - [Retrieve MPG coordinates in B73
      NAM5](#retrieve-mpg-coordinates-in-b73-nam5)
  - [GO annotation](#go-annotation)
  - [DNA methylation at MPGs](#dna-methylation-at-mpgs)
  - [Test for differential methylation at
    MPGs](#test-for-differential-methylation-at-mpgs)
    - [Import cgmaptools files](#import-cgmaptools-files-1)
    - [Methylation difference 500 bp usptream
      TSS](#methylation-difference-500-bp-usptream-tss)
    - [Methylation difference at gene
      body](#methylation-difference-at-gene-body-1)
  - [Map all sRNAs on MPGs](#map-all-srnas-on-mpgs)
  - [Sequence diversity sRNAs mapping
    MPGs](#sequence-diversity-srnas-mapping-mpgs)
  - [RPM sRNAs mapping MPGs](#rpm-srnas-mapping-mpgs)
    - [Plots without pollen](#plots-without-pollen)
  - [Metagene expression profile](#metagene-expression-profile)
    - [Metagene plots](#metagene-plots)
    - [plot_mfg.sh](#plot_mfgsh)
    - [Retrieve CGmap files](#retrieve-cgmap-files)
    - [Methylation plots at the 55
      MPGs](#methylation-plots-at-the-55-mpgs)
    - [Methylation plots for all
      PC-genes](#methylation-plots-for-all-pc-genes)
    - [Methylation plots for all TEs](#methylation-plots-for-all-tes)
    - [Methylation plots for TEs mapped by F5 24-nt
      sRNAs](#methylation-plots-for-tes-mapped-by-f5-24-nt-srnas)
    - [Methylation plots for TEs unmapped by F5 24-nt
      sRNAs](#methylation-plots-for-tes-unmapped-by-f5-24-nt-srnas)
  - [Compare methylation at TEs mapped by F5 24nt vs TEs not
    mapped](#compare-methylation-at-tes-mapped-by-f5-24nt-vs-tes-not-mapped)
    - [Import cgmaptools files](#import-cgmaptools-files-2)
    - [mCG](#mcg-3)
    - [mCHG](#mchg-3)
    - [mCHH](#mchh-3)
- [Analysis 24-PHAS loci](#analysis-24-phas-loci)
  - [Get chr1-chr10 from B73 AGPv2](#get-chr1-chr10-from-b73-agpv2)
  - [Map 24-PHAS loci on B73 NAM5](#map-24-phas-loci-on-b73-nam5)
  - [Methylation at 24-PHAS loci](#methylation-at-24-phas-loci)
  - [Mapping sRNAs at 24-PHAS loci](#mapping-srnas-at-24-phas-loci)
    - [Sequence diversity sRNAs mapping 24-PHAS
      loci](#sequence-diversity-srnas-mapping-24-phas-loci)
    - [RPM sRNAs mapping MPGs](#rpm-srnas-mapping-mpgs-1)
    - [Proportion over all 24-nt
      sRNAs](#proportion-over-all-24-nt-srnas)
- [Analysis 21-PHAS loci](#analysis-21-phas-loci)
  - [Map 21-PHAS loci on B73 NAM5](#map-21-phas-loci-on-b73-nam5)
  - [Methylation at 21-PHAS loci](#methylation-at-21-phas-loci)
  - [Mapping sRNAs at 21-PHAS loci](#mapping-srnas-at-21-phas-loci)
  - [Sequence diversity sRNAs mapping
    MPGs](#sequence-diversity-srnas-mapping-mpgs-1)
  - [RPM sRNAs mapping MPGs](#rpm-srnas-mapping-mpgs-2)
  - [Proportion](#proportion)
  - [Proportion for 24-nt sRNAs mapping at
    21-PHAS](#proportion-for-24-nt-srnas-mapping-at-21-phas)
  - [Cleaveland analysis 21-nt
    phasiRNAs](#cleaveland-analysis-21-nt-phasirnas)
    - [Run cleaveland](#run-cleaveland)
    - [Process in R](#process-in-r)
    - [Check the expression of these 7 genes in Warman SC vs
      pollen](#check-the-expression-of-these-7-genes-in-warman-sc-vs-pollen)
- [TE analysis](#te-analysis)
  - [Mapping](#mapping-3)
  - [Sequence diversity per tissue and
    size](#sequence-diversity-per-tissue-and-size)
    - [All sizes](#all-sizes)
    - [18-25nt](#18-25nt)
    - [24-nt](#24-nt)
  - [RPM per tissue](#rpm-per-tissue)
    - [log2 transformation](#log2-transformation)
  - [TE analysis per TE family](#te-analysis-per-te-family)
    - [Number sequence per family](#number-sequence-per-family)
    - [RPM per TE family](#rpm-per-te-family)
- [TraPR pollen](#trapr-pollen)
  - [Trimming](#trimming-5)
  - [Mapping](#mapping-4)
    - [3p mismatches](#3p-mismatches)
  - [Format](#format)
  - [Merge with previous sRNA data](#merge-with-previous-srna-data)
  - [PCA small RNA expression (Fig.
    4A)](#pca-small-rna-expression-fig-4a-1)
  - [RPM analysis](#rpm-analysis)
    - [sRNA expression overview](#srna-expression-overview)
    - [Sequence diversity](#sequence-diversity-2)
  - [UNITAS](#unitas)
    - [R plotting](#r-plotting-1)
  - [Check for miRNAs](#check-for-mirnas)
  - [Intersect with Trizol data](#intersect-with-trizol-data)
    - [Nucleotide composition](#nucleotide-composition-1)
  - [Notes](#notes)
  - [Authors](#authors)
  - [License](#license)

Scripts related to the paper “RNA on the Move: Argonaute-containing
Vesicles Shuttle Small RNAs in Zea mays pollen”.

# Software dependencies

- sra-toolkit (v3.0.5)
- bedtools (v2.29.1)
- bismark (v0.24.2)
- Cleaveland (v4.5)
- ViennaRNA package (v2.4.2)
- cutadapt (v4.4)
- fastx (v0.0.14)
- bowtie (1.2.1.1)
- UNITAS (v1.9.1)
- samtools (v1.9)
- trim_galore (v.0.6.11)
- R (v4.4.3)
- seqkit (v2.5.1)
- cgmaptools (v0.1.3)
- shortstack (v4.1.2)

# PATH HPC

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project

#  Create a workspace
ws_allocate -F ceph-hdd -r 5 -m johan.zicola@uni-goettingen.de pollen_project 30
Error: Duration longer than allowed for this workspace
       setting to allowed maximum of 30
Info: creating workspace.
/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project
remaining extensions  : 2
remaining time in days: 30
```

# R libraries

``` r
library("tidyverse")
library("DESeq2")
library("ggplot2")
library("ggpubr")
library("gghighlight")
library("DESeq2")
library("Biostrings")
library("VennDiagram")
library("readr")
library("ggvenn")
library("ComplexUpset")
library("tibble")
library("reshape2")
library("dplyr")
library("kableExtra")
library("agricolae")
library("GeneOverlap")
library(data.table)

fasta_to_df <- function(path){
  fasta = readLines(path)
  ids = grepl(">", fasta)
  f = data.frame(
    id = sub(">", "", fasta[ids]),
    sequence = tapply(fasta[!ids], cumsum(ids)[!ids], function(x) {
      paste(x, collapse = "")
    }))
  return(f)
}

make_fasta <-  function(vector_sequence, path_output, sequence_names){
  if(is.vector(vector_sequence)){
    len_seq <- length(vector_sequence)
    Xfasta <- character(len_seq * 2)
    if(missing(sequence_names)){
      Xfasta[c(TRUE, FALSE)] <- paste0(">seq", 1:len_seq)
    } else {
      Xfasta[c(TRUE, FALSE)] <- paste0(">",sequence_names)
    }
    Xfasta[c(FALSE, TRUE)] <- as.character(vector_sequence)
    writeLines(Xfasta, path_output)
  } 
  else {
      stop("Argument is not a vector")
    }
}


plot_nucleotide_composition <- function(seq_list, title="Nucleotide Composition per Position"){

  require(reshape2)
  require(ggplot2)
 
  # Convert list to character vector
  seqs <- unlist(seq_list)
  
  # Split sequences into individual bases
  seq_mat <- do.call(rbind, strsplit(seqs, split = ""))
  
  # Number of positions
  n_pos <- ncol(seq_mat)
  
  # Nucleotide composition per position
  nucs <- c("A", "C", "G", "T")
  
  freq_mat <- sapply(1:n_pos, function(i) {
    table(factor(seq_mat[, i], levels = nucs)) / nrow(seq_mat)
  })
  
  freq_df <- as.data.frame(t(freq_mat))
  freq_df$Position <- 1:n_pos
  
  # Convert to long format
  freq_long <- reshape2::melt(freq_df,
                    id.vars = "Position",
                    variable.name = "Nucleotide",
                    value.name = "Frequency")
  
  ggplot(freq_long, aes(x = Position, y = Frequency, fill = Nucleotide)) +
    geom_col() +
    scale_fill_manual(values = c(
      A = "#4daf4a",
      C = "#377eb8",
      G = "black",
      T = "#e41a1c"
    )) +
    theme_minimal(base_size = 14) +
    labs(
      title = title,
      x = "Position",
      y = "Frequency"
    )
}

plot_sequence_end_frequency_summary <- function(samples, size=24, end=c("5p","3p")) {

  library(dplyr)
  library(ggplot2)

  if(!is.list(samples)){
    stop("samples should be a list of sequences!")
  }
  
  # Keep only sequence of chosen size
  sub_samples <- lapply(samples, function(x) x[nchar(x)==size])
  
  # Replace all T by U
  sub_samples_U <- lapply(sub_samples, function(x) gsub("T","U",x))
  
  # Extract sequences from each sample
  df <- bind_rows(lapply(names(sub_samples_U), function(sample) {

    seqs <- as.character(unlist(sub_samples_U[[sample]]))

    # Remove sequences containing N
    seqs <- seqs[!grepl("N", seqs, ignore.case = TRUE)]
    
    if(end=="5p"){
      Nucleotide = toupper(substr(seqs,1,1))
    } else if(end=="3p"){
      Nucleotide = toupper(substr(seqs, nchar(seqs), nchar(seqs)))
    } else {
      stop("Wrong 'end' argument provided, must be '5p' or '3p'")
    }

    data.frame(
      tissue = sample,
      Length = nchar(seqs),
      Nucleotide = Nucleotide
    )
  }))

  if(end=="5p"){
    title = paste("5' end nucleotide frequency for ", size, "-nt sRNAs", sep="")
    ylabel = "5' end nucleotide frequency (%)"
  } else if(end=="3p"){
    title = paste("3' end nucleotide frequency for ", size, "-nt sRNAs", sep="")
    ylabel = "3' end nucleotide frequency (%)"
  } else {
    stop("Wrong 'end' argument provided, must be '5p' or '3p'")
  }
  
  
  df <- df %>%
    filter(Length == size)

  # Calculate frequencies per sample
  freq <- df %>%
    dplyr::count(tissue, Nucleotide) %>%
    group_by(tissue) %>%
    mutate(Frequency = n / sum(n) * 100) %>%
    ungroup()
  
  freq <- reorder_samples(freq)  

  # Plot
  ggplot(freq, aes(x = tissue, y = Frequency, fill = Nucleotide)) +
    geom_col(position = "stack", width = 0.8) +
    scale_fill_manual(values = c(
      A = "#4daf4a",
      C = "#377eb8",
      G = "black",
      U = "#e41a1c"
    )) +
    labs(
      title = title,
      x = "Sample",
      y = ylabel,
      fill = "Nucleotide"
    ) +
    theme_classic() +
    theme(
      axis.text.x = element_text(angle = 45, hjust = 1),
      plot.title = element_text(hjust = 0.5)
    )
}

reorder_samples <- function(df){
    df$tissue <- factor(df$tissue, levels=c("pollen","SC","F5","F6","F7","F8","F9"), ordered=T)
    return(df)
}

# Source function for GO analysis
source("P:/git_repositories/GOMAP_maize_B73_NAM5/go_functions.R", chdir = T)


chromomap_feature_density <- function(df_features, tilewidth = 10000){
  
  # df_features should contain three variables:
  ## chr (e.g. chr1)
  ## start (e.g. 12000)
  ## end (e.g. 12400)
  
  require(dplyr)
  require(chromoMap)
  require(GenomicRanges)
  require(valr)

  # Create maize chromomap (B73 NAM5)
  chr <- c(
    "chr1", "chr2", "chr3", "chr4", "chr5", "chr6", "chr7", "chr8",
    "chr9", "chr10"
  )
  start <- c("1", "1", "1", "1", "1", "1", "1", "1", "1", "1")
  end <- c(
    "308452471", "243675191", "238017767", "250330460", "226353449",
    "181357234", "185808916", "182411202", "163004744", "152435371"
  )
  
  centromere <- c("137652500", "96730000", "87245000", 
                  "109920000", "105270000", "59037500", 
                  "56967500", "51440000", "56332500", 
                  "51735000")

  chromoMap_file <- data.frame(chr, as.integer(start), as.integer(end), as.integer(centromere))
  
  # Create a Grange object for each TE contained in df_TEs
  gr <- GRanges(df_features[[1]],IRanges(start=df_features[[2]], end=df_features[[3]]))
  
  # Define length chromosome for GRanges (each maize chromosome, B73 NAM5)
  seqlengths <- c(chr1 = 308452471, chr2 = 243675191,
                  chr3 = 238017767, chr4 = 250330460, 
                  chr5 = 226353449, chr6 = 181357234, 
                  chr7 = 185808916, chr8 = 185808916, 
                  chr9 = 163004744, chr10 = 152435371)
  
  # Create tiles of equal length
  bins <- tileGenome(seqlengths, tilewidth = tilewidth, cut.last.tile.in.chrom = TRUE)
  
  # Count the number of original ranges overlapping each bin
  bin_counts <- countOverlaps(bins, gr)
  
  # Turn Granges into bed format
  df_bins <- gr_to_bed(bins)
  # Create a score column containing the number of TE per chromosome bin
  df_bins$score <- bin_counts
  # Keep only chr, start, end, and score
  df_bins2 <- df_bins[,c(1,2,3,5)]
  
  # Create a data.file object for chromoMap. Needs name as first variable.
  anno_file <- df_bins2 %>% mutate(name=rep("name",dim(df_bins)[1]), .before=chrom) %>% filter(score!=0)
  
  # Generate the chromoMap
  chromoMap(list(chromoMap_file),list(anno_file),
          data_based_color_map = T,
          data_type = "numeric",
          plots = "bar",
          heat_map = F)
}
```

    R version 4.0.3 (2020-10-10)
    Platform: x86_64-w64-mingw32/x64 (64-bit)
    Running under: Windows 10 x64 (build 19045)

    Matrix products: default

    locale:
    [1] LC_COLLATE=English_United States.1252 
    [2] LC_CTYPE=English_United States.1252   
    [3] LC_MONETARY=English_United States.1252
    [4] LC_NUMERIC=C                          
    [5] LC_TIME=English_United States.1252    

    attached base packages:
     [1] grid      parallel  stats4    stats     graphics  grDevices
     [7] utils     datasets  methods   base     

    other attached packages:
     [1] VennDiagram_1.7.3           futile.logger_1.4.3        
     [3] Biostrings_2.56.0           XVector_0.28.0             
     [5] gghighlight_0.4.1           ggpubr_0.4.0               
     [7] DESeq2_1.28.1               SummarizedExperiment_1.18.2
     [9] DelayedArray_0.14.1         matrixStats_1.3.0          
    [11] Biobase_2.48.0              GenomicRanges_1.40.0       
    [13] GenomeInfoDb_1.24.2         IRanges_2.22.2             
    [15] S4Vectors_0.26.1            BiocGenerics_0.34.0        
    [17] lubridate_1.9.3             forcats_1.0.0              
    [19] stringr_1.5.1               dplyr_1.1.0                
    [21] purrr_0.3.4                 readr_2.1.5                
    [23] tidyr_1.2.1                 tibble_3.2.1               
    [25] ggplot2_3.4.1               tidyverse_2.0.0            

    loaded via a namespace (and not attached):
     [1] bitops_1.0-7           bit64_4.0.5            RColorBrewer_1.1-3    
     [4] bslib_0.4.1            tools_4.0.3            backports_1.4.1       
     [7] utf8_1.2.4             R6_2.5.1               DBI_1.2.3             
    [10] colorspace_2.1-0       withr_3.0.1            tidyselect_1.2.1      
    [13] bit_4.0.5              compiler_4.0.3         cli_3.6.2             
    [16] formatR_1.14           sass_0.4.9             labeling_0.4.3        
    [19] scales_1.3.0           genefilter_1.70.0      digest_0.6.27         
    [22] rmarkdown_2.25         pkgconfig_2.0.3        htmltools_0.5.2       
    [25] fastmap_1.1.0          rlang_1.0.6            rstudioapi_0.17.0     
    [28] RSQLite_2.3.7          jquerylib_0.1.4        farver_2.1.1          
    [31] generics_0.1.3         jsonlite_1.8.8         gtools_3.9.5          
    [34] vroom_1.6.5            BiocParallel_1.22.0    car_3.1-2             
    [37] RCurl_1.98-1.5         magrittr_2.0.3         GenomeInfoDbData_1.2.3
    [40] Matrix_1.6-5           Rcpp_1.0.12            munsell_0.5.1         
    [43] fansi_1.0.6            abind_1.4-8            lifecycle_1.0.3       
    [46] stringi_1.8.3          yaml_2.2.1             carData_3.0-5         
    [49] zlibbioc_1.34.0        blob_1.2.4             crayon_1.5.3          
    [52] lattice_0.22-6         cowplot_1.1.3          splines_4.0.3         
    [55] annotate_1.66.0        hms_1.1.3              locfit_1.5-9.4        
    [58] knitr_1.42             pillar_1.9.0           ggsignif_0.6.4        
    [61] geneplotter_1.66.0     futile.options_1.0.1   XML_3.99-0.8          
    [64] glue_1.7.0             evaluate_1.0.1         lambda.r_1.2.4        
    [67] vctrs_0.5.2            tzdb_0.4.0             gtable_0.3.1          
    [70] cachem_1.0.6           xfun_0.37              xtable_1.8-4          
    [73] broom_1.0.7            rstatix_0.7.2          survival_3.5-8        
    [76] AnnotationDbi_1.50.3   memoise_2.0.1          timechange_0.3.0   

# Data availability

All data can be download on NCBI (PRJNA1077103)

| SRR         | Sample           | Type           |
|-------------|------------------|----------------|
| SRR28009040 | F5_rep1_sRNA     | sRNA-seq       |
| SRR28009039 | F5_rep2_sRNA     | sRNA-seq       |
| SRR28009038 | F5_rep3_sRNA     | sRNA-seq       |
| SRR36219749 | F6_rep1_sRNA     | sRNA-seq       |
| SRR36219748 | F6_rep2_sRNA     | sRNA-seq       |
| SRR36219746 | F6_rep3_sRNA     | sRNA-seq       |
| SRR36219745 | F7_rep1_sRNA     | sRNA-seq       |
| SRR36219744 | F7_rep2_sRNA     | sRNA-seq       |
| SRR36219743 | F7_rep3_sRNA     | sRNA-seq       |
| SRR36219742 | F8_rep1_sRNA     | sRNA-seq       |
| SRR36219741 | F8_rep2_sRNA     | sRNA-seq       |
| SRR37071539 | F8_rep3_sRNA     | sRNA-seq       |
| SRR36219740 | F9_rep1_sRNA     | sRNA-seq       |
| SRR36219739 | F9_rep2_sRNA     | sRNA-seq       |
| SRR36219747 | F9_rep3_sRNA     | sRNA-seq       |
| SRR28009037 | pollen_rep1_sRNA | sRNA-seq       |
| SRR28009044 | pollen_rep2_sRNA | sRNA-seq       |
| SRR28009036 | SC_B73_1         | sRNA-seq       |
| SRR28009035 | SC_B73_2         | sRNA-seq       |
| SRR28009043 | SC_B73_3         | sRNA-seq       |
| SRR28009046 | 70SC_BS          | PBAT BS-seq    |
| SRR28009046 | 70SC_BS          | PBAT BS-seq    |
| SRR28009045 | 84SC_BS          | PBAT BS-seq    |
| SRR28009045 | 84SC_BS          | PBAT BS-seq    |
| SRR28009041 | 87SC_BS          | PBAT BS-seq    |
| SRR28009041 | 87SC_BS          | PBAT BS-seq    |
| SRR28009042 | pollen_degradome | Degradome      |
| SRRXXXXXXXX | pollen_TraPR     | sRNA-seq TraPR |

Download the raw fastq files using
[sra-tools](https://github.com/ncbi/sra-tools/wiki) (see tutorial in
<https://github.com/johanzi/ncbi_tutorial>).

*PBAT: Post-bisulfite adapter tagging bisulfite-sequencing.*

Download SRR_Acc_List.txt using the SRA Run selector and download the
fastq files.

``` bash
module load sratoolkit

while read name; do
        fastq-dump --split-files $name
done < SRR_Acc_List.txt
```

# Softwares

``` bash
# fastx_toolkit 0.0.13
wget http://hannonlab.cshl.edu/fastx_toolkit/fastx_toolkit_0.0.13_binaries_Linux_2.6_amd64.tar.bz2
tar xf fastx_toolkit_0.0.13_binaries_Linux_2.6_amd64.tar.bz2


# seqkit Version: 2.10.1
# https://github.com/shenwei356/seqkit/releases/tag/v2.10.1
wget https://github.com/shenwei356/seqkit/releases/download/v2.10.1/seqkit_linux_386.tar.gz
tar xf seqkit_linux_386.tar.gz

# ViennaRNA 2.7.1
wget https://www.tbi.univie.ac.at/RNA/download/sourcecode/2_7_x/ViennaRNA-2.7.1.tar.gz
tar -xf ViennaRNA-2.7.1.tar.gz
cd ViennaRNA-2.7.1
./configure --prefix=/user/zicola/u14929/bin/ViennaRNA
make install
```

1.  

# sRNA analysis

## Library structure

sRNA-seq libraries were made with the Small-seq protocol
(Hagemann-Jensen et al. 2018). The trimming includes an additional step
to remove the unique molecular identifiers (UMI).

![](images/library_structure_smallSeq.png)

## Trimming

GWDG HPC SBATCH script

``` bash

#!/bin/bash
#
#SBATCH --job-name=trimming_cutadapt
#SBATCH --nodes=1
#SBATCH --ntasks=6
#SBATCH --cpus-per-task=8
#SBATCH --mem=16000
#SBATCH --output=slurm_log/slurm.%A.%a.out
#SBATCH --error=slurm_log/slurm.%A.%a.err
#SBATCH --partition=medium
#SBATCH --time=00:20:00
#SBATCH --array=1-21

module load apptainer/1.3.4

app_shortcut="apptainer run --bind /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data /sw/container/bioinformatics/cutadapt-5.0.sif"

input_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p smallseq_samples.txt)
name_fastq=$(echo "$input_file" | cut -d. -f1)

# Remove 3' adapter
$app_shortcut cutadapt -a tggaattctcgggtgccaagg --discard-untrimmed $input_file | \
$app_shortcut cutadapt -m 18 -o trimmed_fastq/${name_fastq}.trimmed.fq.gz -

# Convert fastq to fasta
~/bin/seqkit fq2fa trimmed_fastq/${name_fastq}.trimmed.fq.gz -o trimmed_fastq/${name_fastq}.trimmed.fa

# Collapse reads with the same UMI
~/bin/fastx_toolkit/fastx_collapser -i trimmed_fastq/${name_fastq}.trimmed.fa -o trimmed_fastq/${name_fastq}.collapsed.fa

# Remove UMI sequence
$app_shortcut cutadapt -g ^NNNNNNNNCA --discard-untrimmed trimmed_fastq/${name_fastq}.collapsed.fa | \
$app_shortcut cutadapt -m 18 -M 37 -o trimmed_fastq/${name_fastq}.collapsed.trimmed_UMI.fa -
```

## Format data

To perform the PCA of sRNAs expression of the different samples, we
considered every sRNA sequence has a gene and looked at the read count
across all samples. We gathered these raw read count into a matrix that
can then be processed into DESeq2 as a standard gene read count matrix.

Use collapsed reads by `fastx_collapser` which gives the sequence and
the number of times it occurs in a given sample with the number of
occurrences within the fasta header.

Example:

    >1-460089
    TGCAAATCTAACGAAGTGCTCCTGGACG
    >2-206928
    CGTTATTTTACTTATTCCGTGGGTCGGAAGCGGGGCA
    >3-195873
    TTAACACATGCAAATCTAACGAAGTGCTCCTGGACG

The first sequence `TGCAAATCTAACGAAGTGCTCCTGGACG` occurs 460,089 times.

Convert the fasta format so that the number of occurrences comes right
after the sequence:

    TGCAAATCTAACGAAGTGCTCCTGGACG 460089
    CGTTATTTTACTTATTCCGTGGGTCGGAAGCGGGGCA 206928
    TTAACACATGCAAATCTAACGAAGTGCTCCTGGACG 195873

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta

mkdir -p collapsed_fasta/formated

# Collapse fasta files
for i in *.collapsed.trimmed_UMI.fa; do
  ~/bin/fastx_toolkit/fastx_collapser -i $i -o collapsed_fasta/${i%%.*}.fa &
done


# Format and sort data by sequence name
cd collapsed_fasta

for i in *.fa; do
  prefix=$(basename ${i%%.*})
  awk -v RS='\n>' -v ORS='\n>' -v OFS='' -F'\n' '{$1=$1 "\t"}1' $i | \
          awk 'BEGIN {FS = "-"}{print $2}' | awk '{print $2"\t"$1}' | \
          sed '$ d' | sort -k1,1  > formated/${prefix}.txt
done
```

## Merge data

Merge all raw read count into one large matrix with samples in columns
and sequence in rows. We used a java script that creates a bash command
using the unix function `join`. The bash script is then launched and the
output files are `merged_dataset.csv` and
`merged_dataset_with_header.csv`, the only difference being the added
header in the latter.

``` bash
# Convert underscore in hyphens so they suffix stay in the header
rename "_" "-" *txt

# specific the absolute path (. for current directory creates a bug). 
# Don't forget the final slash

# Load java
module load openjdk/17.0.11_9

directory="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/formated/"

java -jar /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/scripts/GenerateDatasetJoinShellScript/dist/GenerateDatasetJoinShellScript.jar \
    -fileEnding txt -directory $directory

# Remove txt suffix that are added in header of the file
sed -i 's/\.txt//g' header.csv

bash merge_datasets.sh
```

``` bash

wc -l merged_dataset.csv
6729317 merged_dataset.csv

# I need to remove the name of the first column (sequence)
sed -i 's/sequence//' header.csv

# Put back underscores in header
sed -i 's/-/_/g' header.csv

# Add header
cat header.csv merged_dataset.csv > cts_with_header.txt

cut -d' ' -f1 merged_dataset.csv > sequences_6M_sRNAs.txt

unix2dos cts_with_header.txt
```

We end up with a total of 6,729,317 sRNAs across all tissues.

``` r
#all_sRNAs_18_37nt <- read.table("data/sequences_6M_sRNAs.txt", quote="\"", comment.char="")

#make_fasta(vector_sequence = all_sRNAs_18_37nt$V1, path_output = "data/all_sRNAs_18_37nt.fa")
```

## Mapping without mismatch

We consider only sRNAs mapping without mismatch to the B73 NAM5 assembly
(chromosomes and scaffolds). Fasta file was obtained on
<https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.fa.gz>

``` bash

# Get B73 NAM5 genome (chromosomes and contigs)
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.fa.gz
gunzip Zm-B73-REFERENCE-NAM-5.0.fa.gz

# Index genome
module load gcc/14.2.0 bowtie/1.3.1 samtools/1.21
srun -p scc-cpu --cpus-per-task=4 --mem=16G --time=02:00:00 bowtie-build \
  -f Zm-B73-REFERENCE-NAM-5.0.fa bowtie_index/index_Zm_B73_NAM5 
```

Create a merge fasta with unique sequence across all samples.

``` bash

cat *fa > merged.fa

seqkit rmdup -s -P merged.fa > merged.collapsed.fa

# Rename reads to have unique names
seqkit replace -p .+ -r "seq_{nr}" merged.collapsed.fa > merged.collapsed.renamed.fa

seqkit stats merged.fa merged.collapsed.fa
processed files:  2 / 2 [======================================] ETA: 0s. done
file                 format  type    num_seqs      sum_len  min_len  avg_len  max_len
merged.fa            FASTA   DNA   10,617,234  281,106,575       18     26.5       37
merged.collapsed.fa  FASTA   DNA    6,729,317  175,142,423       18       26       37

mv merged.collapsed.renamed.fa merged.fa
rm merged.collapsed.fa
```

Map without allowing mismatches (-v 0). Map all samples separately and
also the merged sequences.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/

#!/bin/bash
#SBATCH --job-name=bowtie2
#SBATCH --output=slurm/%x-%j.out
#SBATCH --error=slurm/%x-%j.err
#SBATCH --cpus-per-task=8
#SBATCH --mem=12G
#SBATCH --time=00:40:00
#SBATCH --partition=scc-cpu
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-22

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

# index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"
index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

fasta_file=$(\ls *.fa | sed -n ${SLURM_ARRAY_TASK_ID}p)

bowtie -S -v 0 -x $index --threads 8 -f $fasta_file --al mapped_v0/${fasta_file%%.*}.fa | \
  samtools sort | samtools view -b -o mapped_v0/${fasta_file%%.*}.bam -
```

Keep only mapped reads from the count matrix

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/formated
# retrieve only sequences mapped with 0 mismatches

grep -v ">" /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/mapped_v0/merged.fa > mapped_v0_sequences.txt

wc -l mapped_v0_sequences.txt
4116474 mapped_v0_sequences.txt

grep -w -f mapped_v0_sequences.txt merged_dataset.csv > merged_dataset.mapped_v0.csv

wc -l merged_dataset.mapped_v0.csv
4116474 merged_dataset.mapped_v0.csv

cat header.csv merged_dataset.mapped_v0.csv > cts_mapped_v0_with_header.txt
```

We end up with 4.1 M sRNAs mapped without mismatches.

## Import read count in R

Create coldata.txt text file:

    sample  tissue
    F5_rep1 F5
    F5_rep2 F5
    F5_rep3 F5
    F6_rep1 F6
    F6_rep2 F6
    F6_rep3 F6
    F7_rep1 F7
    F7_rep2 F7
    F7_rep3 F7
    F8_rep1 F8
    F8_rep2 F8
    F8_rep3 F8
    F9_rep1 F9
    F9_rep2 F9
    F9_rep3 F9
    SC_rep1 SC
    SC_rep2 SC
    SC_rep3 SC
    pollen_rep1 pollen
    pollen_rep2 pollen
    pollen_rep3 pollen

``` r
# Import the cts matrix (not gene name is now the row name => required)
cts <- read.table("data/cts_mapped_v0_with_header.txt", header=TRUE, row.names=1, check.names = FALSE)

# Create a more compact R object
saveRDS(cts,"data/cts.Rds")

cts <- readRDS("data/cts.Rds")

# Upload the coldata file
coldata <- read.table("data/coldata.txt", header=T)

# Convert the variables into factors
col_names <- names(coldata)
coldata[,col_names] <- lapply(coldata[,col_names] , factor)

### Check that sample names match in both files
all(colnames(cts) == coldata$sample)
```

### PCA small RNA expression (Fig. 4A)

``` r
# Create a DESeqDataSet object
dds <- DESeqDataSetFromMatrix(countData = cts,
                              colData = coldata,
                              design= ~tissue)

# Variance stabilizing transformation
vsd <- vst(dds, blind=FALSE)

# Create PCA
pcaData <- plotPCA(vsd, intgroup=c("sample", "tissue"), returnData=TRUE)

# Get percentage variation
percentVar <- round(100 * attr(pcaData, "percentVar"))

pcaData <- reorder_samples(pcaData)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")


p <- ggplot(pcaData, aes(PC1, PC2, color=tissue)) +  
  xlab(paste0("PC1: ",percentVar[1],"% variance")) + 
  ylab(paste0("PC2: ",percentVar[2],"% variance")) +  
  theme_bw() +  
  scale_color_manual(values=col) + 
  ggtitle("PCA sRNA expression") + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5))

p + geom_point(size = 3)
```

![](images/PCA_sRNA.png)

### Vesicle fractions only (Fig. 4B)

``` r
cts_sub <- cts[,1:15]
coldata_sub <- coldata[1:15,]

# Create a DESeqDataSet object
dds <- DESeqDataSetFromMatrix(countData = cts_sub,
                              colData = coldata_sub,
                              design= ~tissue)

# Variance stabilizing transformation
vsd <- vst(dds, blind=FALSE)

# Create PCA
pcaData <- plotPCA(vsd, intgroup=c("sample", "tissue"), returnData=TRUE)

# Get percentage variation
percentVar <- round(100 * attr(pcaData, "percentVar"))

col <- c("#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

p <- ggplot(pcaData, aes(PC1, PC2, color=tissue)) +  
  xlab(paste0("PC1: ",percentVar[1],"% variance")) + 
  ylab(paste0("PC2: ",percentVar[2],"% variance")) +  
  theme_bw() +  
  scale_color_manual(values=col) + 
  ggtitle("PCA sRNA expression") + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5))

p + geom_point(size = 3)
```

![](images/PCA_sRNA_vesicles.png)

## Reads per million analysis

Normalize raw read count into reads per million to compare samples with
each other.

``` r
cts <- readRDS("data/cts.Rds")

m_cts <- as.matrix(cts)

# RPM normalize by dividing each value by the sum of the column and multiply by 1e6
rpm <- sweep(m_cts, 2, colSums(m_cts),`/`)
rpm <- rpm * 1e6

# Check, every column should sum to 1e6
colSums(rpm)
# 1e6

# Turn into dataframe
df_RPM <- as.data.frame(rpm)

# Put seq as variable and add size variable
df_RPM <- df_RPM %>% rownames_to_column(var="sequence")
df_RPM$size <- nchar(df_RPM$sequence)

# Set size and sequence as factor
df_RPM$size <- as.factor(df_RPM$size)
df_RPM$sequence <- as.factor(df_RPM$sequence)

df_RPM <- df_RPM %>% relocate(size, .after=sequence)

saveRDS(df_RPM, "data/df_RPM.Rds")

# Turn into a long list

# Move to long list
df_RPM_long <- df_RPM %>% gather(sample, RPM, F5_rep1:pollen_rep3)

# sample as factor
df_RPM_long$sample <- as.factor(df_RPM_long$sample)

# Create a factor tissue, parse first element of the sample name (pollen_rep1 => pollen)
df_RPM_long$tissue <- tstrsplit(df_RPM_long$sample, "_", fixed = TRUE, keep = 1)[[1]]

df_RPM_long$tissue <- as.factor(df_RPM_long$tissue)

# Save object
saveRDS(df_RPM_long, "data/df_RPM_long.Rds")
```

### sRNA expression overview (Fig. 4C)

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")


long_df_rpm_size <- df_RPM_long %>% group_by(size, sample) %>% 
  summarize(RPM=sum(RPM), nb_sequence=n(), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size$tissue <- unlist(lapply(strsplit(as.character(long_df_rpm_size$sample),"_"),`[`,1))
long_df_rpm_size$tissue <- as.factor(long_df_rpm_size$tissue)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), ngroup=n(), sd=sd(RPM), .groups='drop')


long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")


ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("sRNA expression profile") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_all_4M_sRNAs.png)

### Vesicles only

``` r
col <- c("#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84") #,"#8c2d04","#fec44f")

long_df_rpm_size_mean %>% filter(!tissue %in% c("pollen","SC")) %>% 
  ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("RPM for vesicle fractions") +
  ylab("RPM") +
  xlab("Size in nt")+ 
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_vesicles.png)

### Sequence diversity

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_RPM_long_sum <- df_RPM_long %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>% 
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("sRNA sequence diversity") +
  ylab("Number of sRNAs") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_diversity.png)

## 5’ end nucleotide frequency

Reports in plants indicate that AGO proteins have a loading bias toward
siRNAs with specific 5’ end nucleotide, especially adenine. Compare the
profile of the 5’ end nucleotides across samples.

``` r
cts <- readRDS("data/cts.Rds")

# Retrieve sRNAs expressed in each sample
F5 <- rownames(cts[, 1:3][rowSums(cts[, 1:3]) > 0, ])
F6 <- rownames(cts[, 4:6][rowSums(cts[, 4:6]) > 0, ])
F7 <- rownames(cts[, 7:9][rowSums(cts[, 7:9]) > 0, ])
F8 <- rownames(cts[, 10:12][rowSums(cts[, 10:12]) > 0, ])
F9 <- rownames(cts[, 13:15][rowSums(cts[, 13:15]) > 0, ])
SC <- rownames(cts[, 13:15][rowSums(cts[, 16:18]) > 0, ])
pollen <- rownames(cts[, 13:15][rowSums(cts[, 19:21]) > 0, ])

samples <- list(
  pollen = pollen,
  SC = SC,
  F5 = F5,
  F6 = F6,
  F7 = F7,
  F8 = F8,
  F9 = F9
)

plot_sequence_end_frequency_summary(samples, end = "5p", size=21)
plot_sequence_end_frequency_summary(samples, end = "5p", size=22)
plot_sequence_end_frequency_summary(samples, end = "5p", size=23)
plot_sequence_end_frequency_summary(samples, end = "5p", size=24)
```

![](images/5p_21_24nt_sRNAs.png)

We clearly see a bias for A, especially for pollen, F5, and F6.

## 3’ non-templated nucleotide

We found that the mapping rate of collapsed data was low (between 46 and
77%), and we know that 3’ ligation bias can yield to a higher amoung of
cloned sRNAs that do not contain 2’MeO and are potentially modified with
a non-templated 3’ end (adenylation and uridylation are the most studied
post-transcriptional 3’ end modifications in plant sRNAs). We therefore
assessed the proportion of the reads that contain a non-templated 3’
nucleotide by mapping reads allowing a maximum of 2 mismatches.

### Script to identify 3’ non-templated ends

#### find_3prime_non_templated.py

The Python script `find_3prime_non_templated.py` identifies reads with
non-templated 3’ ends and define what is the nucleotide on the read and
on the reference genome (from the strand the read maps to). For each
mapped read with a 3’ end with a mismatch, the script returns the read
ID, the coordinates of the mapped read (contig, ref_start (0-based),
ref_end), the size of the read (read_length), the nucleotide on the
reference genome (ref_base, give the - strand nucleotide if the read
maps to - strand), and the nucleotide on the read (read_base).

For instance:

    read_id contig  ref_start       ref_end strand  read_length     ref_base        read_base
    F350049942L2C002R05800727413:0:0:0:0    chr1    22639   22660   -       21      T       C
    F350049942L1C001R03400696571:0:0:0:0    chr1    33677   33701   -       24      G       A
    F350049942L2C004R02200512129:0:0:0:0    chr1    39285   39303   +       18      G       T
    F350049942L2C004R06100966250:0:0:0:0    chr1    41083   41104   -       21      T       G
    F350049942L2C001R04400393578:0:0:0:0    chr1    41134   41158   -       24      T       A
    F350049942L2C001R07200068296:0:0:0:0    chr1    44701   44725   -       24      C       T
    F350049942L1C003R04401063975:0:0:0:0    chr1    47175   47199   -       24      C       T
    F350049942L2C003R03800855926:0:0:0:0    chr1    47175   47199   -       24      C       T
    F350049942L1C003R04701033117:0:0:0:0    chr1    47201   47225   +       24      T       A

This python3 script require pysam (v0.24.1 used) (install using command
`pip install pysam`).

``` bash

import pysam
import argparse
import sys

parser = argparse.ArgumentParser()
parser.add_argument("bam")
parser.add_argument("reference")
parser.add_argument("--end", type=int, default=1,
                    help="Number of 3-prime terminal bases to inspect")
args = parser.parse_args()

bam = pysam.AlignmentFile(args.bam, "rb")
ref = pysam.FastaFile(args.reference)

out = sys.stdout

out.write("read_id\tcontig\tref_start\tref_end\tstrand\tread_length\t"
          "ref_base\tread_base\n")

for aln in bam.fetch(until_eof=True):
    if aln.is_unmapped or aln.is_secondary or aln.is_supplementary:
        continue

    qlen = aln.query_length
    if qlen is None:
        continue

    pairs = aln.get_aligned_pairs(matches_only=False)

    for qpos, rpos in pairs:
        if qpos is None or rpos is None:
            continue

        if aln.is_reverse:
            terminal = qpos < args.end
        else:
            terminal = qpos >= qlen - args.end

        if not terminal:
            continue

        read_base = aln.query_sequence[qpos].upper()
        ref_base = ref.fetch(
            aln.reference_name, rpos, rpos + 1
        ).upper()

        if aln.is_reverse:
            ref_base = ref_base.translate(str.maketrans("ACGT", "TGCA"))
            read_base = read_base.translate(str.maketrans("ACGT", "TGCA"))

        if read_base != ref_base:
            out.write(
                f"{aln.query_name}\t{aln.reference_name}\t"
                f"{aln.reference_start}\t{aln.reference_end}\t"
                f"{'-' if aln.is_reverse else '+'}\t"
                f"{qlen}\t{ref_base}\t{read_base}\n"
            )

bam.close()
ref.close()
```

#### summary_3p_end.sh

``` bash
#!/bin/bash

# Usage:
# ./summary_3p_end.sh ref.fasta input.bam

if [ $# -lt 1 ] || [ $# -gt 2 ]; then
    echo "Usage: $0 ref.fasta input.bam"
    exit 1
fi

ref="$1"
bam="$2"

module load gcc miniforge3

random_seed=$RANDOM

# Get the directory containing this bash script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Identify reads with 3 prime mismatches in a given aligned bam file ($bam)
# compared to a given reference used for mapping ($ref)
python $SCRIPT_DIR/find_3prime_non_templated.py $bam $ref > ${bam%%.*}.tsv

sample=$(echo "$bam" | cut -d. -f1)

# Remove entries with N if any for reads or reference
awk '{if ($7!="N" && $8!="N") print $0}' ${sample}.tsv > ${sample}.cleaned.tsv
mv ${sample}.cleaned.tsv ${sample}.tsv

# Summarize the substitutions => ${sample}.summary_substitutions.txt
cut -f7-8 ${sample}.tsv | sort | uniq -c | grep -v "ref_base" | awk -v sample="$sample" '{print sample,$2,$3,$1}' OFS='\t' > temp1_$random_seed
value=$(awk '{sum +=$4} END {print sum}' temp1_$random_seed)
awk -v divisor="$value" '{print $4 / divisor}' temp1_$random_seed > temp2_$random_seed
paste temp1_$random_seed temp2_$random_seed > ${sample}.summary_substitutions.txt
sed -i '1 i\sample\tref_3p_base\tread_3p_base\tnumber\tfrequency'  ${sample}.summary_substitutions.txt
rm temp*_$random_seed

# Summarize size distribution => ${sample}.summary_size_distribution.txt
cut -f6 ${sample}.tsv | sort | uniq -c | grep -v "read_length" | awk -v sample="$sample" '{print sample,$2,$1}' OFS='\t' > temp1_$random_seed
value=$(awk '{sum +=$3} END {print sum}' temp1_$random_seed)
awk -v divisor="$value" '{print $3 / divisor}' temp1_$random_seed > temp2_$random_seed
paste temp1_$random_seed temp2_$random_seed > ${sample}.summary_size_distribution.txt
sed -i '1 i\sample\tsize\tnumber_reads\tfrequency'  ${sample}.summary_size_distribution.txt
rm temp*_$random_seed

# Calculate frequencies of each nucleotide for the 3' nucleotide => ${sample}_summary_ACGT.txt

# reference sequence
cut -f7 ${sample}.tsv | sort | uniq -c | sort -k2 | grep -v "ref_base" | sed 's/^ *//' | cut -d' ' -f1 > temp1_ref_$random_seed
value=$(awk '{sum +=$0} END {print sum}' temp1_ref_$random_seed)
awk -v divisor="$value" '{print $1 / divisor}' temp1_ref_$random_seed > temp2_ref_$random_seed

# Calculate frequencies of each nucleotide for the 3' nucleotide of the
# of the read (mismatch)
cut -f8 ${sample}.tsv | sort | uniq -c | sort -k2 | grep -v "read_base" | sed 's/^ *//' | cut -d' ' -f1 > temp1_read_$random_seed
value=$(awk '{sum +=$0} END {print sum}' temp1_read_$random_seed)
awk -v divisor="$value" '{print $1 / divisor}' temp1_read_$random_seed > temp2_read_$random_seed

(echo -e "sample\tnucleotide\tref_3p_base\tread_3p_base" && \
        paste <(echo -e "$sample\n$sample\n$sample\n$sample")  <(echo -e "A\nC\nG\nT") \
        temp2_ref_$random_seed temp2_read_$random_seed) > ${sample}.summary_ACGT.txt

rm temp*_$random_seed
```

### Mapping with two mismatches allowed

Map collapsed reads using two mismatches allowance to be able to
identify sRNAs with non-templated 3’ ends.

``` bash

# Collapse UMI-trimmed data

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta

mkdir mapped_v2

#!/bin/bash
#SBATCH --job-name=bowtie2
#SBATCH --output=slurm/%x-%j.out
#SBATCH --error=slurm/%x-%j.err
#SBATCH --cpus-per-task=8
#SBATCH --mem=12G
#SBATCH --time=00:40:00
#SBATCH --partition=scc-cpu
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-22

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"
fasta_file=$(\ls -1 *.fa | sed -n ${SLURM_ARRAY_TASK_ID}p)

bowtie -S -v 2 -x $index --threads 8 -f $fasta_file --al mapped_v2/${fasta_file%%.*}.fa | \
  samtools sort | samtools view -b -o mapped_v2/${fasta_file%%.*}.bam -
```

Check total number of sequences mapped

``` bash
cd mapped_v2

seqkit stats merged.fa
file       format  type   num_seqs      sum_len  min_len  avg_len  max_len
merged.fa  FASTA   DNA   5,791,325  147,248,521       18     25.4       37
```

We have 5,791,325 sequences mapped with 2 mismatches.

### Summary 3’ end non-templated sRNAs

Retrieve reads with a mismatch at their 3’ end (=non-templated
nucleotide)

``` bash
#!/bin/bash
#
#SBATCH --job-name=summary_3p_end.sh
#SBATCH --partition=scc-cpu
#SBATCH --nodes=1
#SBATCH --mem=10Gb
#SBATCH --cpus-per-task=8
#SBATCH --output=slurm/%x-%A.%a.out
#SBATCH --error=slurm/%x-%A.%a.err
#SBATCH --time=00:30:00
#SBATCH --array=1-21
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load gcc miniforge3

bam=$(\ls -1 *bam | sed -n ${SLURM_ARRAY_TASK_ID}p)

ref="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa"

bash ~/SCRIPTS/diverse/3p_mismatch_identification/summary_3p_end.sh $ref $bam
```

``` bash

# Check number of reads with mismatches
wc -l *tsv | sort -f
    6557 F9_rep3.tsv
    9511 F9_rep2.tsv
   10561 F8_rep2.tsv
   12604 F9_rep1.tsv
   12851 F8_rep1.tsv
   12989 F6_rep2.tsv
   13288 F7_rep3.tsv
   13304 F8_rep3.tsv
   15661 F7_rep1.tsv
   16312 F7_rep2.tsv
   16517 F6_rep1.tsv
   18772 F6_rep3.tsv
   19483 F5_rep3.tsv
   23676 SC_rep1.tsv
   24682 F5_rep1.tsv
   27873 SC_rep3.tsv
   42468 SC_rep2.tsv
   43149 F5_rep2.tsv
   48244 pollen_rep1.tsv
   49713 pollen_rep2.tsv
```

In this table is gathered the statistics of the mapping efficiency using
bowtie with 0 mismatch (-v 0) or 2 mismatches allowed (-v 2), then the
number of sRNAs with 3’ non-templated ends based on the mapping allowing
two mismatches. The % between brackets represents the proportion of the
reads from All reads (second column).

| Sample | All reads | No mismatch (-v 0) | 2 mismatches (-v 2) | 3’ non-templated |
|----|----|----|----|----|
| F5_rep1 | 715,341 | 357,572 (50%) | 592,848 (83%) | 24,682 (3%) |
| F5_rep2 | 1,242,527 | 855,638 (69%) | 1,111,832 (89%) | 43,149 (3%) |
| F5_rep3 | 514,905 | 306,699 (60%) | 424,604 (82%) | 19,483 (4%) |
| F6_rep1 | 526,102 | 318,024 (60%) | 464,117 (88%) | 16,517 (3%) |
| F6_rep2 | 428,968 | 264,854 (62%) | 373,482 (87%) | 12,989 (3%) |
| F6_rep3 | 491,370 | 301,485 (61%) | 424,724 (86%) | 18,772 (4%) |
| F7_rep1 | 475,144 | 286,198 (60%) | 424,016 (89%) | 15,661 (3%) |
| F7_rep2 | 512,130 | 326,204 (64%) | 458,746 (90%) | 16,312 (3%) |
| F7_rep3 | 325,360 | 190,012 (58%) | 278,417 (86%) | 13,288 (4%) |
| F8_rep1 | 389,007 | 237,187 (61%) | 348,564 (90%) | 12,851 (3%) |
| F8_rep2 | 260,300 | 155,662 (60%) | 223,994 (86%) | 10,561 (4%) |
| F8_rep3 | 412,701 | 247,800 (60%) | 366,049 (89%) | 13,304 (3%) |
| F9_rep1 | 345,553 | 183,344 (53%) | 302,070 (87%) | 12,604 (4%) |
| F9_rep2 | 240,758 | 119,346 (50%) | 205,712 (85%) | 9,511 (4%) |
| F9_rep3 | 159,186 | 80,854 (51%) | 127,856 (80%) | 6,557 (4%) |
| pollen_rep1 | 792,800 | 603,140 (76%) | 729,158 (92%) | 48,244 (6%) |
| pollen_rep2 | 767,327 | 576,538 (75%) | 699,844 (91%) | 49,713 (6%) |
| pollen_rep3 | 1,150,629 | 884,046 (77%) | 1,060,977 (92%) | 66,841 (6%) |
| SC_rep1 | 247,656 | 130,461 (53%) | 200,392 (81%) | 23,676 (10%) |
| SC_rep2 | 376,951 | 181,134 (48%) | 302,419 (80%) | 42,468 (11%) |
| SC_rep3 | 242,519 | 111,356 (46%) | 190,282 (78%) | 27,873 (11%) |

Do the analysis on merged sequences:

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/mapped_v2

ref="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa"

bash ~/SCRIPTS/diverse/3p_mismatch_identification/summary_3p_end.sh $ref merged.bam

# Number of reads with 3' mismatches
cut -f1 merged.tsv | grep -v "read_id" > merged_non_templated_read_id.txt

wc -l merged_non_templated_read_id.txt
350162 merged_non_templated_read_id.txt
```

We have 350162 out of 5791325 mapped sequences with 3’ non-templated
nucleotides so about 6%.

Retrieve non-templated sequences:

``` bash
  
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/mapped_v2 

seqkit grep -n -f merged_non_templated_read_id.txt merged.fa > merged_non_templated.fa

seqkit stats merged_non_templated.fa
file                     format  type  num_seqs    sum_len  min_len  avg_len  max_len
merged_non_templated.fa  FASTA   DNA    350,162  8,793,092       18     25.1       37

# Keep only sequences
grep -v ">" merged_non_templated.fa > merged_non_templated.txt
```

Make a matrix with only non-templated sRNAS

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/formated
# retrieve only sequences mapped with 0 mismatches

cp /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/mapped_v2/merged_non_templated.txt .

grep -w -f merged_non_templated.txt merged_dataset.csv > merged_dataset.non_templated.csv

wc -l merged_dataset.non_templated.csv
350162 merged_dataset.non_templated.csv

cat header.csv merged_dataset.non_templated.csv > cts_mapped_non_templated_with_header.txt

# Also get all sRNAs mapping with 2 mismatches
grep -v ">" /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/collapsed_fasta/mapped_v2/merged.fa > mapped_v2_sequences.txt

grep -w -f mapped_v2_sequences.txt merged_dataset.csv > merged_dataset.mapped_v2.csv

wc -l merged_dataset.mapped_v2.csv
5791325 merged_dataset.mapped_v2.csv

cat header.csv merged_dataset.mapped_v2.csv > cts_mapped_v2_with_header.txt
```

### Plotting 3’ nucleotide frequency

#### All templated

``` r
cts <- read.table("data/cts_mapped_v0_with_header.txt", header=TRUE, row.names=1, check.names = FALSE)

# Retrieve sRNAs expressed in each sample
F5 <- rownames(cts[, 1:3][rowSums(cts[, 1:3]) > 0, ])
F6 <- rownames(cts[, 4:6][rowSums(cts[, 4:6]) > 0, ])
F7 <- rownames(cts[, 7:9][rowSums(cts[, 7:9]) > 0, ])
F8 <- rownames(cts[, 10:12][rowSums(cts[, 10:12]) > 0, ])
F9 <- rownames(cts[, 13:15][rowSums(cts[, 13:15]) > 0, ])
SC <- rownames(cts[, 13:15][rowSums(cts[, 16:18]) > 0, ])
pollen <- rownames(cts[, 13:15][rowSums(cts[, 19:21]) > 0, ])

samples <- list(
  pollen = pollen,
  SC = SC,
  F5 = F5,
  F6 = F6,
  F7 = F7,
  F8 = F8,
  F9 = F9
)

plot_sequence_end_frequency_summary(samples, end = "3p", size=21)
plot_sequence_end_frequency_summary(samples, end = "3p", size=22)
plot_sequence_end_frequency_summary(samples, end = "3p", size=23)
plot_sequence_end_frequency_summary(samples, end = "3p", size=24)
```

![](images/3p_templated_21_24nt_sRNAs.png)

#### Non-templated only

``` r
cts <- read.table("data/cts_mapped_non_templated_with_header.txt", header=TRUE, row.names=1, check.names = FALSE)

# Retrieve sRNAs expressed in each sample
F5 <- rownames(cts[, 1:3][rowSums(cts[, 1:3]) > 0, ])
F6 <- rownames(cts[, 4:6][rowSums(cts[, 4:6]) > 0, ])
F7 <- rownames(cts[, 7:9][rowSums(cts[, 7:9]) > 0, ])
F8 <- rownames(cts[, 10:12][rowSums(cts[, 10:12]) > 0, ])
F9 <- rownames(cts[, 13:15][rowSums(cts[, 13:15]) > 0, ])
SC <- rownames(cts[, 13:15][rowSums(cts[, 16:18]) > 0, ])
pollen <- rownames(cts[, 13:15][rowSums(cts[, 19:21]) > 0, ])

samples <- list(
  pollen = pollen,
  SC = SC,
  F5 = F5,
  F6 = F6,
  F7 = F7,
  F8 = F8,
  F9 = F9
)

plot_sequence_end_frequency_summary(samples, end = "3p", size=21)
plot_sequence_end_frequency_summary(samples, end = "3p", size=22)
plot_sequence_end_frequency_summary(samples, end = "3p", size=23)
plot_sequence_end_frequency_summary(samples, end = "3p", size=24)
```

![](images/3p_non_templated_21_24nt_sRNAs.png)

## UNITAS analysis all sRNAs

Run UNITAS on all 4M sRNAs found across libraries

### Install software

Install UNITAS v1.9.1 from GitHub (<https://github.com/d-gebert/unitas>)

``` bash
chmod +x unitas_1.9.1.pl

cpan install Archive::Extract Getopt::Long File::Path LWP::Simple

# LWP::Protocol::https already installed 
perldoc -l LWP::Protocol::https

# Get maize database
perl unitas_1.9.1.pl -refdump -species Zea_mays
```

### Get TE annotation

Get the TE annotation from B73 NAM5:

``` bash

# Integrate TE annotation in UNITAS output

# Download B73 NAM5 TE annotation
wget https://raw.githubusercontent.com/oushujun/MTEC/master/maizeTE02052020
# Note: This version was now put in the "history" folder. A new version is available (maizeTE04092026)
# with 40 new TEs annotated

# I just need to add the prefix "TE|" so that Unitas 
# classifies the mapped sRNAs in the TE category
seqkit replace -p ^ -r "TE|" maizeTE02052020.fa > maizeTE02052020_renamed.fa
```

### Run Unitas

``` bash
# Rename headers of input fasta file with a running number to avoid issue with UNITAS
seqkit replace -p .+ -r "seq_{nr}" all_sRNAs_18_37nt.fa > all_sRNAs_18_37nt.renamed.fa

# Run Unitas
perl unitas_1.9.1.pl -input all_sRNAs_18_37nt.renamed.fa \
    -refseq maizeTE02052020_renamed.fa -species Zea_mays
```

### R plotting

#### Integrate output UNITAS into a R dataframe

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

# Fasta output of UNITAS
df_rRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.rRNA.fas")
df_PC_genes <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.protein_coding.fas")
df_TEs_unitas <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.TE.fas")
df_tRFs_unitas <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.tRNA.fas")

df_RPM_long_unitas <- df_RPM_long %>%
  mutate(category = ifelse((sequence %in% df_tRFs_unitas$sequence),
    "tRNA", ifelse((sequence %in% df_rRFs$sequence), "rRNA",
      ifelse((sequence %in% df_PC_genes$sequence), "PC_genes",
        ifelse((sequence %in% df_TEs_unitas$sequence), "TEs", "others")
      )
    )
  ))

df_RPM_long_unitas$category <- as.factor(df_RPM_long_unitas$category)

df_RPM_long_unitas <- reorder_samples(df_RPM_long_unitas)

saveRDS(df_RPM_long_unitas, "data/unitas/unitas_output_4M/df_RPM_long_unitas.Rds")
```

#### Sequence diversity per category (Fig. 5A)

``` r
df_RPM_long_unitas <- readRDS("data/unitas/unitas_output_4M/df_RPM_long_unitas.Rds")

df_RPM_long_unitas_sum <- df_RPM_long_unitas %>% filter(RPM>0) %>% group_by(category, tissue) %>% summarize(n_sum=n_distinct(sequence), .groups='drop')

col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

# Order categories
df_RPM_long_unitas_sum$category <- 
  factor(df_RPM_long_unitas_sum$category, levels = c("rRNA", "tRNA", "PC_genes", "TEs", "others"))

ggplot(df_RPM_long_unitas_sum, 
             aes(x=tissue, y=n_sum, fill=category)) + 
  geom_bar(stat="identity", position="dodge") + 
  theme_bw() + 
  scale_fill_manual(values=col) +
  ylab("Number of sRNAs") + 
  xlab("") + 
  ggtitle("sRNA sequence diversity") + 
  theme(plot.title = element_text(hjust = 0.5))  + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  scale_y_continuous(labels = scales::comma_format()) 
```

![](images/sRNA_sequence_diversity.png)

``` r
col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

ggplot(df_RPM_long_unitas_sum, aes(x = tissue, y=n_sum, fill=category)) + 
  geom_bar(stat = "identity") +
  theme_bw() + 
  scale_fill_manual(values=col) +
  ylab("Number of sRNAs") + 
  xlab("") + 
  ggtitle("sRNA sequence diversity") + 
  theme(plot.title = element_text(hjust = 0.5))  + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  scale_y_continuous(labels = scales::comma_format()) 
```

![](images/sRNA_sequence_diversity_stack.png)

#### Expression per category (Fig. 5B)

``` r
df_RPM_long_unitas_sum <- df_RPM_long_unitas %>% group_by(category, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df_RPM_long_unitas_mean  <- df_RPM_long_unitas_sum %>% group_by(category, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# Order categories

col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

# Order categories
df_RPM_long_unitas_mean$category <- 
  factor(df_RPM_long_unitas_mean$category, levels = c("rRNA", "tRNA", "PC_genes", "TEs", "others"))

ggplot(df_RPM_long_unitas_mean, aes(x = tissue, y = RPM_mean, fill = category)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  theme_bw() +
  scale_fill_manual(values=col) +
  ylab("RPM") +
  xlab("") +
  ggtitle("sRNA abundance per category") + 
   theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sRNA_expression_unitas.png)

``` r
col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

ggplot(df_RPM_long_unitas_mean, aes(x = tissue, y=RPM_mean, fill=category)) + 
  geom_bar(stat = "identity") +
  theme_bw() + 
  scale_fill_manual(values=col) +
  ylab("RPM") + 
  xlab("") + 
  ggtitle("sRNA expression per category") + 
  theme(plot.title = element_text(hjust = 0.5))  + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  scale_y_continuous(labels = scales::comma_format()) 
```

![](images/sRNA_expression_unitas_stack.png)

## tRF analysis

### Type of tRFs based on UNITAS

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

# Fasta output of UNITAS
df_3p_CCA <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_3p-CCA-tRFs.fas")
df_3p_tRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_3p-tRFs.fas")
df_3p_tiRNA <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_3p-tR-halves.fas")
df_5p_tRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_5p-tRFs.fas")
df_5p_tiRNA <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_5p-tR-halves.fas")
df_misc_tRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_misc-tRFs.fas")
df_tRF_1 <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_tRF-1.fas")
df_tRNA_leader <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.genomic_tRNA-leader.fas")


# Annotate each sRNAs identified as a tRFs
df_RPM_long_tRF <- df_RPM_long %>%
  mutate(category = ifelse((sequence %in% df_3p_CCA$s), "3p-CCA-tRF",
    ifelse((sequence %in% df_3p_tiRNA$s), "3p-tiRNA",
      ifelse((sequence %in% df_3p_tRFs$s), "3p-tRF",
        ifelse((sequence %in% df_5p_tRFs$s), "5p-tRF",
          ifelse((sequence %in% df_5p_tiRNA$s), "5p-tiRNA",
            ifelse((sequence %in% df_misc_tRFs$s), "misc_tRF",
              ifelse((sequence %in% df_tRF_1$s), "tRF-1",
                ifelse((sequence %in% df_tRNA_leader$s), "tRNA-leader",
                  "others"
                )
              )
            )
          )
        )
      )
    )
  ))

# Get rid of what is "others"
df_RPM_long_tRF_clean <-  df_RPM_long_tRF %>% filter(category!="others")

df_RPM_long_tRF <- df_RPM_long_tRF_clean
rm(df_RPM_long_tRF_clean)

df_RPM_long_tRF$category <- as.factor(df_RPM_long_tRF$category)

# Reorder samples
df_RPM_long_tRF <- reorder_samples(df_RPM_long_tRF)

saveRDS(df_RPM_long_tRF, "data/df_RPM_long_tRF.Rds")
```

#### RPM tRF per category

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

df1 <- df_RPM_long_tRF %>% group_by(category, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(category, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# Order categories
#df_RPM_long_unitas_mean$category <- 
 # factor(df_RPM_long_unitas_mean$category, levels = c("rRNA", "tRNA", "PC_genes", "TEs", "others"))

ggplot(df2, aes(x = tissue, y = RPM_mean, fill = category)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("sRNAs expression per category") + 
   theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/unitas_tRF_analysis.png)

#### RPM tRF per category (Fig. 5C)

Remove tRFs that represent very small number of reads.

``` r
col <- c("#d8b365","#f6e8c3","#01665e","#c7eae5")

df3 <- df2 %>% filter(!category %in% c("tRF-1","tRNA-leader","3p-CCA-tRF","misc_tRF"))

df3$category <- factor(df3$category, levels=c("5p-tiRNA", "5p-tRF", "3p-tiRNA", "3p-tRF", "misc_tRF"), ordered=T)
  
ggplot(df3, aes(x = tissue, y = RPM_mean, fill = category)) +
  geom_bar(stat = "identity", position = position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values = col) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("RPM per tRF category") +
  theme(
    axis.text.x = element_text(color = "black"),
    axis.text.y = element_text(color = "black"),
    axis.ticks = element_line(color = "black")
  ) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_per_tRF_category.png)

### Type of tRNA codons

Use gtrnad database
(<https://gtrnadb.org/genomes/eukaryota/Zmays8/Zmays8-seq.html>) and
download the High confidence tRNA sequences (zeaMay8-tRNAs.fa).

``` bash
# Note that the version is frequently changed so this annotation is not available anymore
# Check the current version for maize on the website or use the Zmays7 provided in data

wget https://gtrnadb.org/genomes/eukaryota/Zmays8/zeaMay8-tRNAs.fa

seqkit stats zeaMay8-tRNAs.fa
file              format  type  num_seqs  sum_len  min_len  avg_len  max_len
zeaMay8-tRNAs.fa  FASTA   DNA      1,104   82,769       71       75       91

# Copy in 
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_tRNA


# Load needed softwares
module load gcc/14.2.0 bowtie/1.3.1 samtools/1.21

# Build the bowtie index
bowtie-build -f zeaMay8-tRNAs.fa zeaMay8_tRNAs

# Map all sRNAs without mismatches allowed
srun -p scc-cpu --time=00:40:00 bowtie -n 0 -S --threads 16 -x mapping_tRNA/zeaMay8_tRNAs -f all_sRNAs_18_37nt.fa  | \
    samtools sort | \
    samtools view -bS -F4 -o mapping_tRNA/tRNA_all_mapped_sRNAs.bam &

# reads processed: 4116474
# reads with at least one alignment: 12384 (0.30%)
# reads that failed to align: 4104090 (99.70%)


# Recover seq names of the mapped sRNAs
samtools view tRNA_all_mapped_sRNAs.bam | cut -f1 > mapped_sRNA_seq.txt

# Recover from fasta file
seqkit grep -n -f mapped_sRNA_seq.txt ../all_sRNAs_18_37nt.fa > tRFs_18_37nt.fa

# Retrieve sequence name and tRNA codon
samtools view tRNA_all_mapped_sRNAs.bam | cut -f1,3 > tRNA_mapped_sRNAs_seq_codon.txt

# Keep only the codon name
while read i; do
  gene=$(echo "$i" | cut -f2 | cut -d- -f2,3)
  seq_name=$(echo "$i" | cut -f1)
  sequence=$(grep -A1 -w ">$seq_name" tRFs_18_37nt.fa | grep -v ">")
  echo $sequence $gene
done < tRNA_mapped_sRNAs_seq_codon.txt > tRFs_18_37nt_annotated.txt

# Replace spaces by tabs
cat tRFs_18_37nt_annotated.txt | tr -s " " '\t' > tRFs_18_37nt_annotated.tab.txt
```

``` r
df_RPM_long <-  readRDS("data/df_RPM_long.Rds")

tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF <- merge(df_RPM_long, tRFs_18_37nt_annotate, by="sequence")
```

### RPM for all codons (Supp. figure 2B)

``` r
df_RPM_long_tRF_per_type <- df_RPM_long_tRF %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_tRFs_per_codon.png)

### RPM tRF per codon (Fig. 5D)

Keep top 8 for simpler display.

``` r
# Keep in descending order
top_8_tRNA <- df_RPM_long_tRF_per_type_mean %>% arrange(desc(RPM_mean)) %>% select(tRNA) %>% unique() %>% head(8)

df_RPM_long_tRF_per_type_mean_top_8 <- df_RPM_long_tRF_per_type_mean %>% filter(tRNA %in% top_8_tRNA$tRNA)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")


df_RPM_long_tRF_per_type_mean_top_8 <- reorder_samples(df_RPM_long_tRF_per_type_mean_top_8)

ggplot(df_RPM_long_tRF_per_type_mean_top_8, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for top 8 tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_tRFs_per_codon_top8.png)

### RPM tRF per size (Supp. figure 2A)

``` r
df_RPM_long <-  readRDS("data/df_RPM_long.Rds")
df_tRFs <- fasta_to_df("data/tRFs_18_37nt.fa")

df_RPM_long_tRF <- df_RPM_long %>% filter(sequence %in% df_tRFs$sequence)

long_df_rpm_size <- df_RPM_long_tRF %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("tRF - Expression levels (RPM)")+
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/tRF_RPM.png)

## rRF analysis

### rRFs mapping to the 45S (Fig. 5E)

Use one 45S copy (B73 NAM5 chr6-22379319-22394870) to do the mapping
with one mismatch allowed.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_45S

# Load needed softwares
module load gcc/14.2.0 bowtie/1.3.1 samtools/1.21

# Build the bowtie index
bowtie-build -f 45S_maize_1copy/45S.fa 45S_maize_1copy/45S

# Map with 1 mismatch allowed
bowtie -n 1 -l 37 -S --threads 4 -x 45S_maize_1copy/45S -f ../all_sRNAs_18_37nt.fa | samtools sort | samtools view -bS -F4 -o all_sRNAs_18_37nt_mapped_45S.bam

# reads processed: 4116474
# reads with at least one alignment: 147497 (3.58%)
# reads that failed to align: 3968977 (96.42%)

# 140396 map to + strand (0), 7101 map to - strand
samtools view all_sRNAs_18_37nt_mapped_45S.bam | cut -f2 | sort | uniq -c
 140396 0
   7101 16

# Retrieve seq in fasta
samtools view all_sRNAs_18_37nt_mapped_45S.bam | cut -f1 > seqID.txt

seqkit grep -n -f seqID.txt ../all_sRNAs_18_37nt.fa > all_sRNAs_18_37nt_45S.fa

# Get seq sRNA and start coordinate
# SAM file are 1-based start coordinate
samtools view all_sRNAs_18_37nt_mapped_45S.bam | cut -f10,4 > all_sRNAs_18_37nt_mapped_45S_start_map.txt
```

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

all_sRNAs_18_37nt_mapped_45S_start_map <- read.delim("data/all_sRNAs_18_37nt_mapped_45S_start_map.txt", header=FALSE)

colnames(all_sRNAs_18_37nt_mapped_45S_start_map) <- c("pos","sequence")

# Now merge dataset
df_45S_mapped <- merge(all_sRNAs_18_37nt_mapped_45S_start_map, df_RPM_long, by="sequence")

# Save Rds
saveRDS(df_45S_mapped, "data/df_45S_mapped.Rds")
```

BED 45S subunits

    cat ~/genomes/45S_maize_1copy/annotations.bed
    45S     0       1811    18S
    45S     1963    2120    5.8S
    45S     2341    5724    26S

Now plot RPM in function of position

``` r
df_45S_mapped <- readRDS("data/df_45S_mapped.Rds")

df1 <- df_45S_mapped %>% group_by(sample, tissue, sequence, pos) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(pos, sequence, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df2 <- reorder_samples(df2)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 %>% filter(RPM_mean > 100) %>%
  ggplot(aes(x = pos, y = RPM_mean)) +
  geom_point(aes(colour=tissue),size = 1.5) +
  scale_color_manual(values=col) + 
  annotate("rect", xmin = 0, xmax = 1811, ymin = 0, ymax = 250000, alpha = 0.1) +
  annotate("rect", xmin = 1963, xmax = 2120, ymin = 0, ymax = 250000, alpha = 0.1) +
  annotate("rect", xmin = 2341, xmax = 5724, ymin = 0, ymax = 250000, alpha = 0.1) +
  theme_bw() +
  ylab("RPM") +
  xlab("Position 45S") +
  ggtitle("RPM 45S-mapped sRNAs") +
  theme(axis.text.x = element_text(color = "black"), axis.text.y = element_text(color = "black"), axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format()) +
  scale_x_continuous(labels = scales::comma_format())
```

![](images/RPM_45S_mapped_sRNAs.png)

Peak at position 1959: CGACACGACTCTCGGCAA

Peak at 2092: TGGCGGAGGGCACGTCTGCCTGGGCGTCACGC and
TGGCGGAGGGCACGTCTGCCTGGGCGTCACG

Peak at 4062 for F8 and F9: GCCGGAGGTAGGGTCCAGCGGCCGGAAGAGCACCGCA

Peak at 4878: GCCCCTCCTTTTGGCTCCAAGGCCCGGCCT

These 4 sRNAs map to + strand and without mismatch to the 45S.

``` r
kable(df2 %>% arrange(desc(RPM_mean)) %>% head(20))  %>% kable_styling(bootstrap_options = c("striped", "hover", "condensed"))
```

Most abundant rRFs:

| pos | sequence | tissue | RPM_mean | nb_sequence | sd |
|----|----|----|----|----|----|
| 1959 | CGACACGACTCTCGGCAA | F9 | 231499.67 | 3 | 163952.734 |
| 1959 | CGACACGACTCTCGGCAA | F8 | 118305.03 | 3 | 66312.585 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACGC | F9 | 90659.88 | 3 | 13115.426 |
| 1959 | CGACACGACTCTCGGCAA | F7 | 74630.93 | 3 | 20746.379 |
| 4879 | GCCCCTCCTTTTGGCTCCAAGGCCCGGCCT | F9 | 73669.13 | 3 | 17677.409 |
| 4062 | GCCGGAGGTAGGGTCCAGCGGCCGGAAGAGCACCGCA | F9 | 67452.57 | 3 | 26435.505 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACGC | F8 | 66427.94 | 3 | 23942.221 |
| 4062 | GCCGGAGGTAGGGTCCAGCGGCCGGAAGAGCACCGCA | F7 | 50522.03 | 3 | 15724.306 |
| 4062 | GCCGGAGGTAGGGTCCAGCGGCCGGAAGAGCACCGCA | F8 | 49964.42 | 3 | 23609.954 |
| 1959 | CGACACGACTCTCGGCAA | F6 | 48342.91 | 3 | 18248.180 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACGC | SC | 40852.09 | 3 | 26366.963 |
| 4879 | GCCCCTCCTTTTGGCTCCAAGGCCCGGCCT | F8 | 40506.62 | 3 | 17957.277 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACG | F9 | 38198.13 | 3 | 9456.749 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACGC | F7 | 37843.11 | 3 | 24079.786 |
| 4879 | GCCCCTCCTTTTGGCTCCAAGGCCCGGCCT | F7 | 34141.24 | 3 | 21622.217 |
| 5693 | CTGAGATCCAGCCCCGCGTCGCACGGATTCGT | F9 | 30928.71 | 3 | 13181.271 |
| 2092 | TGGCGGAGGGCACGTCTGCCTGGGCGTCACG | F8 | 30340.13 | 3 | 10679.953 |
| 4365 | CCGCCGCGTGCCGGCCGGGGGACGGACCGGGAA | SC | 25811.75 | 3 | 16461.215 |
| 4840 | CGTTATTTTACTTATTCCGTGGGTCGGAAGCGGGGCA | SC | 25243.21 | 3 | 4187.012 |
| 4879 | GCCCCTCCTTTTGGCTCCAAGGCCCGGCCT | F6 | 24490.61 | 3 | 15280.992 |

#### 45S-mapped rRFs RPM per size

``` r
df1 <- df_45S_mapped %>% group_by(sample, tissue, size) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(tissue, size) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 <- reorder_samples(df2)

ggplot(df2, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("45S-mapped sRNA RPM") +
  ylab("RPM") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_45S_mapped_sRNA_by_size.png)

### sRNA mapping to the 5S (Supplementary Figure 3)

Take one copy annotated by barrnap
(<https://github.com/tseemann/barrnap>) 116 bp
(chr2:227623504..227623619).

``` bash

module load gcc bowtie

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_5S

# Create fasta file with the 5S sequence
cat 5S_maize_1copy.fa
>5S_rRNA chr2:227623504..227623619
ATGCGATCATACCAGCACTAAAGCACCGGATCCCATCAGAACTCCGAAGTTAAGCGTGCTTGGGCGAGAGTAGTACTAGGATGGGTGACCTCCTGGGAAGTCCTCGTGTTGCATTC

# Build the bowtie index
bowtie-build -f 5S_maize_1copy.fa 5S_rRNA

# Map with 1 mismatch allowed
bowtie -n 1 -l 37 -S --threads 4 -x 5S_rRNA -f ../all_sRNAs_18_37nt.fa | samtools sort | samtools view -bS -F4 -o all_sRNAs_18_37nt_mapped_5S.bam
 
# reads processed: 4116474
# reads with at least one alignment: 3318 (0.08%)
# reads that failed to align: 4113156 (99.92%)

# 3056 map to + strand (0), 262 map to - strand
samtools view all_sRNAs_18_37nt_mapped_5S.bam | cut -f2 | sort | uniq -c
   3056 0
    262 16


# Most map on + strand (577)

# Get seq sRNA and start coordinate
# SAM file are 1-based start coordinate
samtools view all_sRNAs_18_37nt_mapped_5S.bam | cut -f10,4 > all_sRNAs_18_37nt_mapped_5S_start_map.txt
```

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

all_sRNAs_18_37nt_mapped_5S_start_map <- read.delim("data/all_sRNAs_18_37nt_mapped_5S_start_map.txt", header=FALSE)

colnames(all_sRNAs_18_37nt_mapped_5S_start_map) <- c("pos","sequence")

# Now merge dataset
df_5S_mapped <- merge(all_sRNAs_18_37nt_mapped_5S_start_map, df_RPM_long, by="sequence")

# Save Rds
#saveRDS(df_5S_mapped, "data/df_5S_mapped.Rds")

#df_5S_mapped <- readRDS("data/df_5S_mapped.Rds")

df1 <- df_5S_mapped %>% group_by(sample, tissue, sequence, pos) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(pos, sequence, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df2 <- reorder_samples(df2)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 %>% filter(RPM_mean > 0) %>%
  ggplot(aes(x = pos, y = RPM_mean)) +
  geom_point(aes(colour=tissue),size = 1.5) +
  scale_color_manual(values=col) + 
  theme_bw() +
  ylab("RPM") +
  xlab("Position 5S") +
  ggtitle("RPM 5S-mapped sRNAs") +
  theme(axis.text.x = element_text(color = "black"), axis.text.y = element_text(color = "black"), axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format()) +
  scale_x_continuous(labels = scales::comma_format())
```

![](images/RPM_5S_mapped_sRNA.png)

#### 5S-mapped rRFs RPM per size

``` r
df1 <- df_5S_mapped %>% group_by(sample, tissue, size) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(tissue, size) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), sd=sd(RPM_sum), .groups='drop')

df2 <- reorder_samples(df2)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df2, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("5S-mapped sRNA RPM") +
  ylab("RPM") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_5S_mapped_sRNA_by_size.png)

### tRF/rRF list use for filtering

``` r
df_rRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.rRNA.fas")
df_tRFs <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.tRNA.fas")

# Combine sequences of tRFs and rRFs
list_rRF_tRF_sequences <- unique(c(df_rRFs$sequence, df_tRFs$sequence))

saveRDS(list_rRF_tRF_sequences, "data/list_rRF_tRF_sequences.Rds")
# 276355

list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")
```

276,355 sequences were identified as tRFs/rRFs.

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt.Rds")

list_unique_sRNAs_pollen <- lapply(list_unique_sRNAs, function(x) x[x %in% list_unique_sRNAs$pollen])

saveRDS(list_unique_sRNAs_pollen, "data/list_unique_sRNAs_18_37nt_pollen_with_rRFs_tRFs.Rds")

list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

list_unique_sRNAs_clean <- lapply(list_unique_sRNAs, function(x) x[!x %in% list_rRF_tRF_sequences])

saveRDS(list_unique_sRNAs_clean, "data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

# Export a fasta file

seq_unique_clean <- unique(unlist(list_unique_sRNAs_clean))
# 3840119

make_fasta(seq_unique_clean, "data/all_18_37nt_pollen_wo_rRFs_tRFs.fa")

# Get list of sRNAs only present in pollen

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_pollen <- lapply(list_unique_sRNAs, function(x) x[x %in% list_unique_sRNAs$pollen])

saveRDS(list_unique_sRNAs_pollen, "data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")
```

1.  

# Genes analysis

Retrieve sRNAs mapping to genes and identify on which genes they map.

## Extract exons and introns

``` bash

 module load gcc bedops bedtools2 bowtie

# Get fasta from exons and introns
cd /user/zicola/u14929/genomes/B73_NAM5


# Retrieve exons and intron features from gff3
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3

awk '$3 == "exon"' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3 > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.bed
awk '$3 == "intron"' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3 > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.bed

# Convert to bed and merge overlapping features
gff2bed < Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.bed | bedtools merge -i - > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.bed

gff2bed < Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.bed | bedtools merge -i - > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.bed

# Get fasta sequences
bedtools getfasta -fi Zm-B73-REFERENCE-NAM-5.0.fa -bed Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.bed > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.fa

bedtools getfasta -fi Zm-B73-REFERENCE-NAM-5.0.fa -bed Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.bed > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.fa

# Concatenate all sequences into one fasta sequence
grep -v "^>" Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.fa | tr --delete '\n' > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa
# Add header
sed -i '1 i\>exon' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa

# Concatenate all sequences into one
grep -v "^>" Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.fa | tr --delete '\n' > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa
# Add header
sed -i '1 i\>intron' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa




# Create bowtie indexes
mkdir bowtie_index_exon_intron

# Index exons
srun -p scc-cpu bowtie-build -f Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa bowtie_index_exon_intron/exon

# Index introns
srun -p scc-cpu bowtie-build -f Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa bowtie_index_exon_intron/intron
```

``` bash
seqkit stats Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa
file                                                              format  type  num_seqs     sum_len     min_len     avg_len     max_len
Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa  FASTA   DNA          1  64,661,205  64,661,205  64,661,205  64,661,205

seqkit stats Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa
file                                                                format  type  num_seqs      sum_len      min_len      avg_len      max_len
Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa  FASTA   DNA          1  115,401,792  115,401,792  115,401,792  115,401,792
```

Exon cover 64.6M bases and introns 115,4M bases

``` bash

module load bedtools2

bedtools merge -i Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.merged.bed

awk -F'\t' 'BEGIN{SUM=0}{ SUM+=$3-$2 }END{print SUM}' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.merged.bed
174934126
```

Genes cover 175Mb.

``` r
175/3500
# 5% genome

64.6/3500
# 1.8% genome

115.4/3500
# 3.3%
```

## Mapping

Use only non-structural sRNA for mapping to avoid the artifact of sRNAs
mapping introns or exons overlapping rDNA

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_PC_genes

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

# Path UNITAS gene-mapped sRNAs

sRNA_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/unitas_output_4M/fasta/unitas.protein_coding.fas"

# All reads have the same name (>1), will cause an issue in samtools. I need to rename uniquely each read

awk '/^>/ {print ">read_" ++i; next} {print}' $sRNA_genes > unitas.protein_coding.renamed.fas

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_exon_intron/intron"
bowtie -a -S -l 37 -n 0 -x $index --threads 8 -f unitas.protein_coding.renamed.fas | \
  samtools sort | samtools view -F 4 -b -o sRNAs_genes_introns.bam -

# reads processed: 1347239
# reads with at least one alignment: 193077 (14.33%)
# reads that failed to align: 1154162 (85.67%)

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_exon_intron/exon" 
bowtie -a -S -l 37 -n 0 -x $index --threads 8 -f unitas.protein_coding.renamed.fas | \
  samtools sort | samtools view -F 4 -b -o sRNAs_genes_exons.bam -

# reads processed: 1347239
# reads with at least one alignment: 1138393 (84.50%)
# reads that failed to align: 208846 (15.50%)

samtools fasta sRNAs_genes_introns.bam > sRNAs_genes_introns.fa
samtools fasta sRNAs_genes_exons.bam > sRNAs_genes_exons.fa

seqkit stats unitas.protein_coding.renamed.fas sRNAs_genes_exons.fa sRNAs_genes_introns.fa
processed files:  3 / 3 [======================================] ETA: 0s. done
file                               format  type   num_seqs     sum_len  min_len  avg_len  max_len
unitas.protein_coding.renamed.fas  FASTA   DNA   1,347,239  35,779,851       18     26.6       37
sRNAs_genes_exons.fa               FASTA   DNA   1,583,936  42,147,933       18     26.6       37
sRNAs_genes_introns.fa             FASTA   DNA   3,307,042  74,134,448       18     22.4       37

# I multiple mapping reads so I need to collapse

samtools fasta sRNAs_genes_introns.bam | ~/bin/fastx_toolkit/fastx_collapser -o sRNAs_genes_introns.fa

samtools fasta sRNAs_genes_exons.bam | ~/bin/fastx_toolkit/fastx_collapser -o sRNAs_genes_exons.fa

seqkit stats unitas.protein_coding.renamed.fas sRNAs_genes_exons.fa sRNAs_genes_introns.fa
processed files:  3 / 3 [======================================] ETA: 0s. done
file                               format  type   num_seqs     sum_len  min_len  avg_len  max_len
unitas.protein_coding.renamed.fas  FASTA   DNA   1,347,239  35,779,851       18     26.6       37
sRNAs_genes_exons.fa               FASTA   DNA   1,138,393  30,806,595       18     27.1       37
sRNAs_genes_introns.fa             FASTA   DNA     193,077   4,610,149       18     23.9       37
```

## R import

``` r
df_PC_genes <- fasta_to_df("data/unitas/unitas_output_4M/fasta/unitas.protein_coding.fas")
df_introns <- fasta_to_df("data/annotated_sRNAs/sRNAs_genes_introns.fa")
df_exons <- fasta_to_df("data/annotated_sRNAs/sRNAs_genes_exons.fa")

df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_RPM_long_genes <- df_RPM_long %>% filter(sequence %in% df_PC_genes$sequence)

df_RPM_long_genes_annotated <- df_RPM_long_genes %>%
  mutate(category = ifelse((sequence %in% df_exons$sequence),
    "exons", ifelse((sequence %in% df_introns$sequence), "introns", "others")
      )
    )

df_RPM_long_genes_annotated$category <- as.factor(df_RPM_long_genes_annotated$category)

df_RPM_long_genes_annotated <- reorder_samples(df_RPM_long_genes_annotated)

saveRDS(df_RPM_long_genes_annotated, "data/df_RPM_long_genes.Rds")
```

## Sequence diversity

``` r
df_RPM_long_genes_annotated <- readRDS("data/df_RPM_long_genes.Rds")

df_RPM_long_sum <- df_RPM_long_genes_annotated %>% filter(RPM>0) %>% group_by(size, tissue, category) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)
```

``` r
df_RPM_long_sum %>% ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping at PC genes") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_sRNA_PC_genes.png)

### Exons

``` r
df_RPM_long_sum %>% filter(category=="exons") %>%
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping at exons") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_sRNA_exons.png)

### Introns

``` r
df_RPM_long_sum %>% filter(category=="introns") %>%
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping at introns") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_sRNA_introns.png)

## Abundance

``` r
long_df_rpm_size <- df_RPM_long_genes_annotated %>% group_by(size, sample, tissue, category) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue, category) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)


long_df_rpm_size_mean %>%  
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Expression of sRNAs mapping at PC-genes") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_sRNA_PC_genes.png)

### Exons

``` r
long_df_rpm_size_mean %>%  filter(category=="exons") %>%
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Expression of sRNAs mapping at exons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_sRNA_exons.png)

### Introns

``` r
long_df_rpm_size_mean %>%  filter(category=="introns") %>%
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Expression of sRNAs mapping at introns") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_sRNA_introns.png)

## Nucleotide composition

``` r
plot_nucleotide_composition(df_exons$sequence, "sRNAs mapping at exons")
plot_nucleotide_composition(df_introns$sequence, "sRNAs mapping at introns")
```

![](images/nucleotide_composition_sRNA_exons.png)

![](images/nucleotide_composition_sRNA_introns.png)

## Types of genes mapped

``` bash

mkdir /user/zicola/u14929/genomes/B73_NAM5/

awk '$3 == "gene"' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3 > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.gff

# All are PC genes
grep -v "protein_coding" Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.bed
# No return

gff2bed < Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.gff > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.bed

# Put geneID in 4th column
cut -f10 Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.bed | cut -d'=' -f2 | cut -d';' -f1 > geneID

cut -f1-3 Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.bed > tmp1

paste tmp1 geneID > gene.bed

# Remove duplicates entries
sort gene.bed | uniq > gene.clean.bed

wc -l gene.clean.bed
39756 gene.clean.bed


# Get only gene ID as headers of the fasta sequences
bedtools getfasta -fi Zm-B73-REFERENCE-NAM-5.0.fa -bed gene.clean.bed -nameOnly > bowtie_index_genes/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.fa

# Create bowtie index
cd bowtie_index_genes/

srun -p scc-cpu bowtie-build -f Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gene.fa B73_NAM5_genes

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_PC_genes

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_genes/B73_NAM5_genes"

bowtie -a -S -l 37 -n 0 -x $index --threads 8 -f unitas.protein_coding.renamed.fas | samtools view -F 4 -b -o sRNAs_genes.bam -

# reads processed: 1347239
# reads with at least one alignment: 1246183 (92.50%)
# reads that failed to align: 101056 (7.50%)


# Read ID and Read sequence is on first and tenth columns of the bam file, respectively
read_4405       0       Zm00001eb324920 1198    255     24M     *       0       0       AAAATTGATGGAATGAACTTATGA 


# Check total number of genes mapped

samtools view sRNAs_genes.bam | cut -f3 | sort | uniq | wc -l
30259
```

We have sRNAs mapping 30259/39756 genes using to build bowtie index.

I could use a threshold of what genes are most mapped.

``` bash

samtools view sRNAs_genes.bam | cut -f3 | sort | uniq -c | sort -r > sRNAs_genes_count.txt

head -n20 sRNAs_genes_count.txt
  57775 Zm00001eb334630
  37948 Zm00001eb344440
  34125 Zm00001eb034290
  30205 Zm00001eb405880
  21599 Zm00001eb290800
  21502 Zm00001eb265890
  19615 Zm00001eb414870
  19606 Zm00001eb115600
  19076 Zm00001eb229550
  13071 Zm00001eb133110
  12900 Zm00001eb083880
  12654 Zm00001eb192290
  12356 Zm00001eb243430
  11496 Zm00001eb034240
  11400 Zm00001eb240590
  11335 Zm00001eb125070
  11078 Zm00001eb051860
  10772 Zm00001eb022840
  10728 Zm00001eb191790
  10463 Zm00001eb116850
```

The top of the list are very long genes so I need to correct number of
sRNA mapped by the length of each gene

``` bash

cd /user/zicola/u14929/genomes/B73_NAM5

awk '{print $3-$2}' gene.clean.bed > size_genes

paste gene.clean.bed size_genes > gene.clean.length.bed
```

Put the two files in R and merge results

### GO enrichment analysis

``` r
gene_B73 <- read.delim("data/gene.clean.length.bed", header=FALSE)
colnames(gene_B73) <- c("chr","start","end","geneID","length")

sRNAs_genes_count <- read.table("data/sRNAs_genes_count.txt", quote="\"", comment.char="")
colnames(sRNAs_genes_count) <- c("sRNA_count","geneID")

sRNAs_genes_count_info <- merge(gene_B73, sRNAs_genes_count, by="geneID")

# Correct sRNA read count by gene length
sRNAs_genes_count_info$norm_sRNA_read_count <- sRNAs_genes_count_info$sRNA_count/sRNAs_genes_count_info$length

top_100 <- sRNAs_genes_count_info %>% arrange(desc(norm_sRNA_read_count)) %>% head(100) %>% select(geneID)

list_ego_results <- ego_analysis(top_100$geneID)

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)
```

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="BP") %>%
  head(17) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("BP GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="MF") %>%
  head(14) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("MF GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="CC") %>%
  head(10) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("CC GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

1.  

# miRNA analysis

I notice that some miRNA such as miR2275c-5p is not matching between
UNITAS and mirbase.

``` bash
# Download list of mature miRNAs
wget https://www.mirbase.org/download/mature.fa

# Subset only miRNAs annotated in maize
seqkit grep -n -r -p '"Zea mays"' mature.fa > mature_zma.fa

# Replace U by T
cut -d' ' -f1 mature_zma.fa | sed 's/U/T/g' > mature_zma_U_to_T.fa

# Check number of sequences
grep -v ">" mature_zma_U_to_T.fa | sort | wc -l
325

# Unique sequences
grep -v ">" mature_zma_U_to_T.fa | sort | uniq | wc -l
207
```

### Expression levels

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")

df_miRNA$size <- nchar(df_miRNA$sequence)

df_miRNA$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA$id)

# Keep only one entry by sequence
df_miRNA_RPM_annotated <- merge(df_RPM_long, df_miRNA, by="sequence")

df_miRNA_RPM_annotated$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA_RPM_annotated$id)
#df_miRNA_RPM_annotated$miR_family <- str_extract(df_miRNA_RPM_annotated$id, "miR[0-9]+")

df_miRNA_RPM_annotated_dup_removed <- df_miRNA_RPM_annotated %>% dplyr::select(sequence, RPM, sample, tissue, miR_family) %>% unique()

df_miRNA_unique <- df_miRNA_RPM_annotated_dup_removed %>% select(sequence) %>% unique() %>% droplevels()
# 39 miRNAs identified

make_fasta(vector_sequence = as.vector(df_miRNA_unique$sequence), path_output = "data/annotated_sRNAs/miRNA.fa")

df1 <- df_miRNA_RPM_annotated_dup_removed %>% group_by(miR_family, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(miR_family, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# There are 6 colors
col <- c("#8c510a","#f6e8c3","#d8b365","#c7eae5","#01665e","#5ab4ac","#a6cee3")

df2 <- reorder_samples(df2)


# Keep famililes with miRNA with RPM > 10
list_family_to_keep <- unlist(as.vector(df2 %>% filter(RPM_mean > 10) %>% select(miR_family) %>% unique()))


df2 %>% filter(miR_family %in% list_family_to_keep) %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = miR_family)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) + scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("miRNA abundance") + 
   theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_miRNA_family.png)

Get a summary of RPM per tissue and miRNA

``` r
df1 <- df_miRNA_RPM_annotated %>% group_by(sequence, id, size.x, miR_family, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

write_delim(df1, "data/miRNAs_RPM_summary.txt", delim="\t")
```

39 unique sequences found. Export them in fasta for degradome analysis.

``` r
df_miRNA <- df_miRNA_RPM_annotated %>% dplyr::select(sequence, miR_family) %>% unique()

length(unique(df_miRNA$sequence))
# 39
length(unique(df_miRNA$miR_family))
# 18

make_fasta(as.vector(unique(df_miRNA$sequence)), path_output = "data/miRNA_present.fa")
```

1.  

# Pollen degradome analysis

## library structure

Degradome library was made according to [Li et al.,
2018](https://doi.org/10.1186/s13007-019-0524-7).

![](images/library_structure_PARE.png)

*Degradome library structure*

Image made with the SnapGene software (www.snapgene.com).

## Trimming

Remove the 5’ sequence matching the EcoP15I recognition site, then the
3’ sequence containing the 3’ adaptor sequence, then remove all trimmed
sequences that are not 27-nt in length (expected length of the cutting
site of EcoP15I downstream of the recognition site).

``` bash

#!/bin/bash
#
#SBATCH --job-name=trimming_cutadapt
#SBATCH --nodes=1
#SBATCH --ntasks=6
#SBATCH --cpus-per-task=8
#SBATCH --mem=16000
#SBATCH --output=slurm_log/slurm.%A.%a.out
#SBATCH --error=slurm_log/slurm.%A.%a.err
#SBATCH --partition=medium
#SBATCH --time=00:20:00

module load apptainer/1.3.4

app_shortcut="apptainer run --bind/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data /sw/container/bioinformatics/cutadapt-5.0.sif"

# Trimming
$app_shortcut cutadapt -j 0 -g AGCAG --discard-untrimmed SRR28009042.fastq | \
$app_shortcut cutadapt -j 0 -a AGATCGGAAGAGCACAC --discard-untrimmed - | \
$app_shortcut cutadapt -j 0 -m 27 -M 27 -o SRR28009042.trimmed.fq -

# Comvert fastq into fasta
seqkit fq2fa SRR28009042.trimmed.fq -o SRR28009042.trimmed.fasta

seqkit stats SRR28009042.trimmed.fasta
file                       format  type    num_seqs      sum_len  min_len  avg_len  max_len
SRR28009042.trimmed.fasta  FASTA   DNA   30,680,884  828,383,868       27       27       27
```

30.68M (30,680,884) reads retained after trimming.

## Cleaveland analysis

Clone Cleaveland repository from
<https://github.com/MikeAxtell/CleaveLand4> and install dependencies
(see Cleaveland documentation).

``` bash

# Get cDNA sequences from B73 NAM5
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.cdna.fa.gz
gunzip Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.cdna.fa.gz
```

Install RNA-Vienna (2.7.1) <https://www.tbi.univie.ac.at/RNA/>

``` bash
wget https://www.tbi.univie.ac.at/RNA/download/sourcecode/2_7_x/ViennaRNA-2.7.1.tar.gz

tar -zxvf ViennaRNA-2.7.1.tar.gz
cd ViennaRNA-2.7.1
./configure --prefix=~/bin/ViennaRNA/bin
make install

# Test
RNAplex --version
RNAplex 2.7.1

# Install perl module
```

#### Generate degradome density file

Normal run to initiate the build of the degradome \_dd file using 2
miRNAs sequences (doesn’t matter what sequences but cleaveland need the
-u argument).

``` bash
# Generate miR168a_sRNA.fa
cat miR168a_sRNA.fa
>zma-miR168a-5p
AGAAUCUUGAUGAUGCUGCA
>zma-miR168a-3p
CCCGCCUUGCACCAAGUGAA
```

``` bash

#!/bin/bash
#
#SBATCH --job-name=Cleaveland
#SBATCH --mem=10G
#SBATCH --time=00:40:00
#SBATCH --partition=medium
#SBATCH --output=job-%x-%j.out # will be saved as job-{name}-{jobid}.out
#SBATCH --error=job-%x-%j.err # will be saved as job-{name}-{jobid}.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load gcc bowtie samtools

# Run cleaveland
~/bin/CleaveLand4/CleaveLand4.pl -e SRR28009042.trimmed.fasta -u miR168a_sRNA.fa \
  -n Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.cdna.fa \
  -o degradome_plots_miR166a -t > miR166a.txt
```

### Understand p-value calculation

SRR28009042.trimmed.fasta_dd.txt provides the following information in
header:

    # TranscriptomeCharacters   131706600
    # Mean Degradome Read Size  27
    # Estimated effective Transcriptome Size    129748047
    # Category 0    20803
    # Category 1    27670
    # Category 2    725444
    # Category 3    577507
    # Category 4    1735961

The Estimated effective Transcriptome Size (in nt) and the number of
degradome peak of each category is given.

Description of p-value calculation from Cleaveland4 manual:

> The p-value takes into account both the noise in the degradome density
> file and the quality of the small RNA-transcriptome alignment. First,
> the chances of observing a degradome ‘peak’ of the given category by
> random chance is calculated. The chance is the total number of peaks
> of the given category divided by the effective transcriptome size\*.
> Then, the quality of the alignment is simply the rank of the alignment
> in the GSTAr alignment file (which is either sorted by MFE ratio
> \[default\] or by Allen et al. score). The p-value is calculated as
> the binomial probability of observing one or more ‘hits’ in ‘x’ trials
> given probability ‘c’, where ‘x’ is the rank of the alignment, and ‘c’
> is the chance described above.

> The effective transcriptome size is the total number of bases in the
> transcriptome - (n \* mean_read_size), where ‘n’ is the number of
> transcripts. This adjustment accounts for the fact that the very ends
> of the transcripts could not possibly have any mapped 5’ ends.

``` r
transcriptome_size <- 129748047
p_cat0 <- 20803/transcriptome_size
p_cat1 <- 27670/transcriptome_size
p_cat2 <- 725444/transcriptome_size
p_cat3 <- 577507/transcriptome_size
p_cat4 <- 1735961/transcriptome_size

# If the sRNA X returns 4 aligments in GSTAr, Cleaveland order them by decreasing MFEratio (or increasing Allen's score) and assign a p-value to each

# First alignment is category 0
pbinom(0, size=1, prob=p_cat0, lower.tail=F)
# 0.0001603338

# Second alignment is category 1
pbinom(0, size=2, prob=p_cat1, lower.tail=F)
# 0.0004264735

# Third alignment is category 3
pbinom(0, size=3, prob=p_cat3, lower.tail=F)
# 0.01329362

# Fourth alignment is category 4
pbinom(0, size=4, prob=p_cat4, lower.tail=F)
# 0.05245339
```

The 3 first alignments return a significant p-values but not the fourth.
This because it much more likely for a sRNA to map a degradome peak of
category 4 because there are many more of these peaks.

## HPC implementation

HPC implementation =\> See slide 776 Pollen PWT

- Change of script GSTAr.pl =\> GSTAr_v1.pl to create a more complex
  unique job identifier to avoid concurrent GSTAr runs to use the same
  temporary files.

``` bash
# Old job ID function
#my $id_file = int(rand(10000));
# New job ID function
my $id_file = int(gettimeofday * 100000000);
```

## Analysis miRNAs

Analyze the 39 miRNAs identified in our data.

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/degradome/cleaveland_analysis

module load gcc/14.2.0 bowtie/1.3.1

srun --time=03:00:00 --mem=500M -p scc-cpu perl ~/bin/CleaveLand4/GSTAr_v1-0/GSTAr_v1.pl -t miRNA_present.fa Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.cdna.fa > GSTAR_output/miRNA_present.gstar.txt &

# Next step on ASUS workstation (because HPC misses perl libraries)
perl ~/bin/CleaveLand4/CleaveLand4.pl -g GSTAR_output/miRNA_present.gstar.txt -d SRR28009042.trimmed.fasta_dd.txt -o degradome_plots -t > miRNA_results.txt
```

``` r
# Get significant hits
df_cleaveland_raw <- read.delim("data/cleaveland_analysis/miRNAs/miRNA_results.txt", 
                                header=TRUE, skip = 8)

# Retrieve query sRNAs and target region from column "Sequence"
df_cleaveland <- df_cleaveland_raw %>% 
  separate(Sequence, c("target_seq", "query_seq"),sep = "&", remove=F)

# Change Us to Ts
df_cleaveland$target_seq <- gsub("U", "T", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("U", "T", df_cleaveland$query_seq)

# Remove hyphens from sequences (prevent querying afterwards)
df_cleaveland$target_seq <- gsub("-", "", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("-", "", df_cleaveland$query_seq)

# Get unique geneID
df_cleaveland <- df_cleaveland %>% 
  separate(Transcript, c("geneID", "Tnum"),sep = "_", remove = F)


df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")
df_miRNA$size <- nchar(df_miRNA$sequence)
df_miRNA$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA$id)

df_miRNA_sub <- df_miRNA %>% select(sequence,miR_family) %>% unique()

df_cleaveland_miRNA <- merge(df_cleaveland, df_miRNA_sub, by.x="query_seq", by.y="sequence")

df_cleaveland_miRNA <- df_cleaveland_miRNA %>% relocate(miR_family, .before="DegradomeCategory")

write_delim(df_cleaveland_miRNA, "data/cleaveland_analysis/miRNAs/miRNAs_results_summary.txt", delim="\t")

df_cleaveland_cleaned <- df_cleaveland_miRNA %>% filter(DegradomePval < 0.05) %>%
  filter(DegradomeCategory %in% c("0","1"))

# Number of genes targeted
length(unique(df_cleaveland_cleaned$geneID))
# 19

# Number of miRNAs overlapping target genes
length(unique(df_cleaveland_cleaned$query_seq))
# 11

writeLines(unique(df_cleaveland_cleaned$geneID))
```

11 miRNAs target 19 genes

Zm00001eb000690 Zm00001eb052070 Zm00001eb071830 Zm00001eb074460
Zm00001eb113950 Zm00001eb135910 Zm00001eb169410 Zm00001eb183200
Zm00001eb186770 Zm00001eb192810 Zm00001eb215560 Zm00001eb249840
Zm00001eb254300 Zm00001eb269150 Zm00001eb322280 Zm00001eb326550
Zm00001eb404260 Zm00001eb429450 Zm00001eb430300

Get names of the plots.

``` r
plot_names <- df_cleaveland_cleaned %>% filter(geneID %in% unique(df_cleaveland_cleaned$geneID)) %>% dplyr::select(Tplot_file_path)

write_delim(plot_names, "data/cleaveland_analysis/miRNAs/plot_names_miRNA.txt", col_names = F)
```

Copy only these plots.

``` bash

while read i; do
  cp $i subset_plots/
done < plot_names_miRNA.txt
```

### Targets of miR166

``` r
df_cleaveland_cleaned %>% filter(miR_family=="miR166") %>% dplyr::select(geneID) %>% unique()
```

Zm00001eb000690 =\> HD-ZIP/Rolled leaf 2 Zm00001eb404260 =\>
HD-ZIP/Rolled leaf 1

### Targets of miR168

``` r
df_cleaveland_cleaned %>% filter(miR_family=="miR168") %>% dplyr::select(geneID) %>% unique()
```

0 genes targeted.

### Targets of miR156

``` r
df_cleaveland_cleaned %>% filter(miR_family=="miR156") %>% dplyr::select(geneID) %>% unique()
```

Zm00001eb169410 (squamosa promoter-binding-like protein 16)
Zm00001eb322280 (SBP-box transcription factor) Zm00001eb192810

### Targets of miR159

``` r
df_cleaveland_cleaned %>% filter(miR_family=="miR159") %>% dplyr::select(geneID) %>% unique()
```

Zm00001eb254300 (CDP-diacylglycerol–serine O-phosphatidyltransferase 1)

### Targets of miR396

``` r
df_cleaveland_cleaned %>% filter(miR_family=="miR396") %>% dplyr::select(geneID) %>% unique()
```

Zm00001eb113950\
Zm00001eb215560\
Zm00001eb071830\
Zm00001eb052070\
Zm00001eb430300\
Zm00001eb269150

### Summary table miRNAs

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")

df_miRNA$size <- nchar(df_miRNA$sequence)

df_miRNA$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA$id)

# Keep only one entry by sequence
df_miRNA_RPM_annotated <- merge(df_RPM_long, df_miRNA, by="sequence")

df_miRNA_RPM_annotated$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA_RPM_annotated$id)
#df_miRNA_RPM_annotated$miR_family <- str_extract(df_miRNA_RPM_annotated$id, "miR[0-9]+")

df_miRNA_RPM_annotated_dup_removed <- df_miRNA_RPM_annotated %>% dplyr::select(sequence, RPM, sample, tissue, miR_family) %>% unique() %>% droplevels()

df_miRNA_RPM_annotated_dup_removed_cleaveland <- df_miRNA_RPM_annotated_dup_removed %>% filter(sequence %in% unique(df_cleaveland_cleaned$query_seq))

# Move tissue in columns
df_miRNA_RPM_cleaned <- df_miRNA_RPM_annotated_dup_removed_cleaveland %>% select(sequence, RPM, tissue) #%>% filter(RPM>0)

# Mean per tissue
df_miRNA_RPM_cleaned1 <- df_miRNA_RPM_cleaned %>% group_by(tissue, sequence) %>% 
  summarize(RPM=sum(RPM), nb_sequence=n(), .groups='drop') %>% 
  arrange(RPM)

df_miRNA_RPM_cleaned1$mean <- df_miRNA_RPM_cleaned1$RPM/df_miRNA_RPM_cleaned1$nb_sequence

df_miRNA_RPM_cleaned2 <- df_miRNA_RPM_cleaned1 %>% select(tissue,sequence,mean)

colnames(df_miRNA_RPM_cleaned2) <- c("tissue","sequence","RPM")

# Turn df to wide

df_miRNA_RPM_cleaned3 <- reshape(data=as.data.frame(df_miRNA_RPM_cleaned2),
                                 idvar="sequence",
                                 v.names="RPM",
                                 timevar="tissue",
                                 direction="wide")
                              
# Merge with cleaveland
df_cleaveland_cleaned_sub <- df_cleaveland_cleaned %>% select(query_seq,miR_family,geneID) %>% unique()

df_miRNA_RPM_cleaveland <- merge.data.frame(df_cleaveland_cleaned_sub, df_miRNA_RPM_cleaned3, by.x="query_seq", by.y="sequence")

# Export
write_delim(df_miRNA_RPM_cleaveland, "data/cleaveland_analysis/miRNAs/df_miRNA_RPM_cleaveland.txt", col_names = T)
```

## Analysis 5p-tRFs

Test if 5p-tRFs are able to cleave TE transcripts, as shown in Martinez
et al 2017 (10.1093/nar/gkx103).

### Retrieve 5p-rRFs

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

df_RPM_long_tRF_5p <- df_RPM_long_tRF %>% dplyr::filter(category=="5p-tRF")
# 31647

seq_tRF <- as.character(unique(df_RPM_long_tRF_5p$sequence))
#  1507

#seq_tRF_18_24 <- seq_tRF[nchar(seq_tRF) %in% c(18,19,20,21,22,23,24)]
# 937

#seq_tRF_19 <- seq_tRF[nchar(seq_tRF)==19]
# 153

# Export as fasta

make_fasta(seq_tRF, "data/seq_tRF_18_29.fa")

#make_fasta(seq_tRF_18_24, "data/seq_tRF_18_24.fa")
```

### GSTAr alignment

Use TE annotation from Ou Shujun
(<https://raw.githubusercontent.com/oushujun/MTEC/master/maizeTE02052020>).

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/degradome/cleaveland_analysis

# Split fasta into files of 50 sequences to go faster
#seqkit split seq_tRF_18_24.fa -s 50 -O fasta_files_tRF

seqkit split seq_tRF_18_29.fa -s 50 -O fasta_files_tRF_18_29

# Fasta TE
# Download B73 NAM5 TE annotation
wget https://raw.githubusercontent.com/oushujun/MTEC/master/maizeTE02052020

# Replace hashes and slashes by underscores
sed 's/#/_/g' maizeTE02052020.fa | sed 's/\//_/g' > maizeTE02052020_renamed.fa
```

``` bash

#!/bin/bash
#
#SBATCH --job-name=GSTAR_mapping
#SBATCH --mem=500M
#SBATCH --time=05:00:00
#SBATCH --partition=medium
#SBATCH --output=slurm.%A.out
#SBATCH --error=slurm.%A.err
#SBATCH --array=1-31

module load gcc/14.2.0 bowtie/1.3.1

input_fasta=$(ls -1 fasta_files_tRF_18_29/*fa | sed -n ${SLURM_ARRAY_TASK_ID}p)
name_fasta=$(basename "$input_fasta")

perl ~/bin/CleaveLand4/GSTAr_v1-0/GSTAr_v1.pl -t $input_fasta maizeTE02052020_renamed.fa > GSTAR_output_TE/${name_fasta%.*}.gstar.txt 

mv $input_fasta fasta_processed
```

``` bash
sbatch run_GSTAR_tRF.sh
```

### Degradome density file

``` bash

# Generate miR168a_sRNA.fa
cat miR168a_sRNA.fa
>zma-miR168a-5p
AGAAUCUUGAUGAUGCUGCA
>zma-miR168a-3p
CCCGCCUUGCACCAAGUGAA

conda activate bioinfo

# Run cleaveland
~/bin/CleaveLand4/CleaveLand4.pl -e SRR28009042.trimmed.fasta -u miR168a_sRNA.fa \
  -n maizeTE02052020_renamed.fa \
  -o degradome_plots_miR166a -t > miR168a_results_TE.txt

mv SRR28009042.trimmed.fasta_dd.txt SRR28009042.trimmed.fasta_dd_TE.txt
```

``` bash
# Set MFEratio threshold to 0.75

~/bin/CleaveLand4/CleaveLand4.pl -u seq_tRF_18_24.fa \
  -n maizeTE02052020_renamed.fa -d SRR28009042.trimmed.fasta_dd_TE.txt \
  -o degradome_plots_TE_tRF_18_24 -r 0.75 -t > miR168a_results_TE.txt
```

### Merge GSTAr output

Keep one header for all

``` bash

head -n 8 GSTAR_output_TE/seq_tRF_18_29.part_001.gstar.txt > GSTAR_output_TE/header.txt

# Then remove the first 8 lines of all output files

for i in GSTAR_output_TE/seq*.gstar.txt; do
  sed -i 1,8d $i
done

cat GSTAR_output_TE/header.txt  GSTAR_output_TE/*.gstar.txt  > GSTAR_output_TE/concatenated_results_rRF_TEs.txt
```

### Cleaveland run

Run on Asus Workstation because I can’t install Math::CDF Perl module on
the HPC

``` bash

cd /home/zicola/cleaveland_analysis

perl ~/bin/CleaveLand4/CleaveLand4.pl -g tRF_18_29nt_TEs/concatenated_results_rRF_TEs.txt -d SRR28009042.trimmed.fasta_dd_TE.txt -n maizeTE02052020_renamed.fa -o tRF_18_29nt_TEs/degradome_plots -t > tRF_18_29nt_TEs_results.txt
```

### Import in R

``` r
# Get significant hits
df_cleaveland_raw <- read.delim("data/cleaveland_analysis/tRF_5p_TEs/tRF_18_29nt_TEs_results.txt", 
                                header=TRUE, skip = 8)

# Retrieve query sRNAs and target region from column "Sequence"
df_cleaveland <- df_cleaveland_raw %>% 
  separate(Sequence, c("target_seq", "query_seq"),sep = "&", remove=F)

# Change Us to Ts
df_cleaveland$target_seq <- gsub("U", "T", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("U", "T", df_cleaveland$query_seq)

# Remove hyphens from sequences (prevent querying afterwards)
df_cleaveland$target_seq <- gsub("-", "", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("-", "", df_cleaveland$query_seq)

#write_delim(df_cleaveland_miRNA, "data/cleaveland_analysis/tRF_18_24nt_TEs/tRF_18_24nt_TEs_results_summary.txt", delim="\t")


df_cleaveland_cleaned <- df_cleaveland %>% filter(DegradomePval < 0.05)# %>%
#filter(DegradomeCategory %in% c("0","1"))

# 12 sig

# Adjusted p-valuue
df_cleaveland$adj.p <- p.adjust(df_cleaveland$DegradomePval, method = "BH")
# Nothing is then significant



# Number of miRNAs overlapping target genes
length(unique(df_cleaveland_cleaned$query_seq))
# 12

writeLines(unique(df_cleaveland_cleaned$Tplot_file_path))
```

### 19-nt 5p-rRFs

``` r
df_cleaveland_19nt <- df_cleaveland %>% filter(nchar(query_seq)==19) %>% droplevels()

sum(df_cleaveland_19nt$DegradomePval < 0.05)
# 3 significant hits

tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor) %>% droplevels()

df_cleaveland_19nt_annotated <- merge(df_cleaveland, tRFs_18_37nt_annotate, by.x="query_seq",by.y="sequence")

length(unique(df_cleaveland_19nt_annotated$query_seq))
# 22
```

#### TE targeted

``` r
df_cleaveland_19nt_annotated$Transcript 
```

#### Expression

``` r
df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")

df_RPM_long_tRF_5ptRF <- df_RPM_long_tRF_annotated %>% dplyr::filter(category=="5p-tRF") %>% dplyr::filter(size==19) %>% filter(sequence %in% df_cleaveland_19nt_annotated$query_seq) %>% droplevels() 

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_5ptRF %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

### Plot RPM per tissue - 5p-tRFs with cleaveland hits

Check what codons are the tRFs matching TEs

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

list_rRF_TEs <- df_cleaveland$query_seq

df_RPM_long_tRF_cleaveland <- df_RPM_long_tRF %>% dplyr::filter(sequence %in% list_rRF_TEs) %>% droplevels()


df1 <- df_RPM_long_tRF_cleaveland %>% group_by(sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df2, aes(x = tissue, y = RPM_mean, fill=tissue)) +
  geom_bar(stat = "identity", position = position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values = col) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("RPM per tRF category") +
  theme(
    axis.text.x = element_text(color = "black"),
    axis.text.y = element_text(color = "black"),
    axis.ticks = element_line(color = "black")
  ) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format())
```

### Plot RPM per tissue and size - 5p-tRFs with cleaveland hits

``` r
long_df_rpm_size <- df_RPM_long_tRF_cleaveland %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("tRF - Expression levels (RPM)")+
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### Plot RPM per tissue - all 5p-tRFs

Compare to all 5p-tRFs

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

list_rRF_TEs <- df_cleaveland$query_seq

df_RPM_long_tRF_5ptRF <- df_RPM_long_tRF %>% dplyr::filter(category=="5p-tRF") %>% droplevels()


df1 <- df_RPM_long_tRF_5ptRF %>% group_by(sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df2, aes(x = tissue, y = RPM_mean, fill=tissue)) +
  geom_bar(stat = "identity", position = position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values = col) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("RPM per tRF category") +
  theme(
    axis.text.x = element_text(color = "black"),
    axis.text.y = element_text(color = "black"),
    axis.ticks = element_line(color = "black")
  ) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format())
```

### Plot RPM per tissue and size - all 5p-tRFs

``` r
long_df_rpm_size <- df_RPM_long_tRF_5ptRF %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("tRF - Expression levels (RPM)")+
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

Focus on 18-24

``` r
long_df_rpm_size <- df_RPM_long_tRF_5ptRF %>% dplyr::filter(size %in% c(18,19,20,21,22,23,24)) %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("tRF - Expression levels (RPM)")+
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### RPM for all codons - cleaveland

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")

df_RPM_long_tRF_cleaveland <- df_RPM_long_tRF_annotated %>% dplyr::filter(sequence %in% list_rRF_TEs) %>% droplevels()

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_cleaveland %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

19-nt only

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")

df_RPM_long_tRF_cleaveland <- df_RPM_long_tRF_annotated %>% dplyr::filter(sequence %in% list_rRF_TEs) %>% droplevels() %>%  dplyr::filter(size==19)

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_cleaveland %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

### RPM for all codons - all

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")


df_RPM_long_tRF_5ptRF <- df_RPM_long_tRF_annotated %>% dplyr::filter(category=="5p-tRF") %>% droplevels()

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_5ptRF %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

### 19-nt all

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")

df_RPM_long_tRF_5ptRF <- df_RPM_long_tRF_annotated %>% dplyr::filter(category=="5p-tRF") %>% dplyr::filter(size==19) %>% droplevels() 

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_5ptRF %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

## Analysis 3p-tRFs

### Retrieve 3p-rRFs

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

df_RPM_long_tRF_3p <- df_RPM_long_tRF %>% dplyr::filter(category=="3p-tRF")

seq_tRF <- as.character(unique(df_RPM_long_tRF_3p$sequence))
#  706

# Export as fasta
make_fasta(seq_tRF, "data/seq_tRF_3p.fa")
```

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/degradome/cleaveland_analysis

seqkit split seq_tRF_3p.fa -s 50 -O fasta_files_tRF_3p
```

### GSTAr alignment

``` bash

#!/bin/bash
#
#SBATCH --job-name=GSTAR_mapping
#SBATCH --mem=500M
#SBATCH --time=05:00:00
#SBATCH --partition=medium
#SBATCH --output=slurm.%A.out
#SBATCH --error=slurm.%A.err
#SBATCH --array=1-15

module load gcc/14.2.0 bowtie/1.3.1

input_fasta=$(ls -1 fasta_files_tRF_3p/*fa | sed -n ${SLURM_ARRAY_TASK_ID}p)
name_fasta=$(basename "$input_fasta")

perl ~/bin/CleaveLand4/GSTAr_v1-0/GSTAr_v1.pl -t $input_fasta maizeTE02052020_renamed.fa > GSTAR_output_TE/${name_fasta%.*}.gstar.txt 

mv $input_fasta fasta_processed
```

``` bash
sbatch run_GSTAR_tRF.sh
```

### Merge GSTAr output

Keep one header for all

``` bash

head -n 8 GSTAR_output_TE/seq_tRF_3p.part_001.gstar.txt > GSTAR_output_TE/header.txt

# Then remove the first 8 lines of all output files

for i in GSTAR_output_TE/seq*.gstar.txt; do
  sed -i 1,8d $i
done

cat GSTAR_output_TE/header.txt  GSTAR_output_TE/*.gstar.txt  > GSTAR_output_TE/concatenated_results_3p_rRF_TEs.txt
```

### Cleaveland run

Run on Asus Workstation because I can’t install Math::CDF Perl module on
the HPC

``` bash

cd /home/zicola/cleaveland_analysis

perl ~/bin/CleaveLand4/CleaveLand4.pl -g concatenated_results_3p_rRF_TEs.txt -d SRR28009042.trimmed.fasta_dd_TE.txt -n maizeTE02052020_renamed.fa -o tRF_3p_TEs/degradome_plots -t > tRF_3p_TEs_results.txt
```

### Import in R

``` r
# Get significant hits
df_cleaveland_raw <- read.delim("data/cleaveland_analysis/tRF_3p_TEs/tRF_3p_TEs_results.txt", 
                                header=TRUE, skip = 8)

# Retrieve query sRNAs and target region from column "Sequence"
df_cleaveland <- df_cleaveland_raw %>% 
  separate(Sequence, c("target_seq", "query_seq"),sep = "&", remove=F)

# Change Us to Ts
df_cleaveland$target_seq <- gsub("U", "T", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("U", "T", df_cleaveland$query_seq)

# Remove hyphens from sequences (prevent querying afterwards)
df_cleaveland$target_seq <- gsub("-", "", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("-", "", df_cleaveland$query_seq)

#write_delim(df_cleaveland_miRNA, "data/cleaveland_analysis/tRF_18_24nt_TEs/tRF_18_24nt_TEs_results_summary.txt", delim="\t")

df_cleaveland_cleaned <- df_cleaveland %>% filter(DegradomePval < 0.05)# %>%
  #filter(DegradomeCategory %in% c("0","1"))

# Number of miRNAs overlapping target genes
length(unique(df_cleaveland_cleaned$query_seq))
# 22

writeLines(unique(df_cleaveland_cleaned$Tplot_file_path))
```

### Plot RPM per tissue - 3p-tRFs with cleaveland hits

Check what codons are the tRFs matching TEs

``` r
df_RPM_long_tRF <- readRDS("data/df_RPM_long_tRF.Rds")

list_rRF_TEs <- df_cleaveland$query_seq

df_RPM_long_tRF_cleaveland <- df_RPM_long_tRF %>% dplyr::filter(sequence %in% list_rRF_TEs) %>% droplevels()


df1 <- df_RPM_long_tRF_cleaveland %>% group_by(sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df2, aes(x = tissue, y = RPM_mean, fill=tissue)) +
  geom_bar(stat = "identity", position = position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values = col) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("RPM per tRF category") +
  theme(
    axis.text.x = element_text(color = "black"),
    axis.text.y = element_text(color = "black"),
    axis.ticks = element_line(color = "black")
  ) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_y_continuous(labels = scales::comma_format())
```

### Plot RPM per tissue and size - 3p-tRFs with cleaveland hits

``` r
long_df_rpm_size <- df_RPM_long_tRF_cleaveland %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("tRF - Expression levels (RPM)")+
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### RPM for all codons - cleaveland

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")

df_RPM_long_tRF_cleaveland <- df_RPM_long_tRF_annotated %>% dplyr::filter(sequence %in% list_rRF_TEs) %>% droplevels()

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_cleaveland %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

### RPM for all codons - all

``` r
tRFs_18_37nt_annotate <- read.delim("data/tRFs_18_37nt_annotated.tab.txt", header=FALSE)

colnames(tRFs_18_37nt_annotate) <- c("sequence","tRNA")
tRFs_18_37nt_annotate <- tRFs_18_37nt_annotate %>% mutate_at(1:2, as.factor)

df_RPM_long_tRF_annotated <- merge(df_RPM_long_tRF, tRFs_18_37nt_annotate, by="sequence")


df_RPM_long_tRF_5ptRF <- df_RPM_long_tRF_annotated %>% dplyr::filter(category=="3p-tRF") %>% droplevels()

df_RPM_long_tRF_per_type <- df_RPM_long_tRF_5ptRF %>% group_by(tRNA, sample, tissue) %>% summarize(RPM_sum=sum(RPM))

df_RPM_long_tRF_per_type_mean  <- df_RPM_long_tRF_per_type %>% group_by(tRNA, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

df_RPM_long_tRF_per_type_mean <- reorder_samples(df_RPM_long_tRF_per_type_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

ggplot(df_RPM_long_tRF_per_type_mean, aes(x = tRNA, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("tRNA codons") +
  ggtitle("RPM for all tRNA codons") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  theme(axis.text.x = element_text(angle=90, hjust=1))+
  scale_y_continuous(labels = scales::comma_format())
```

1.  

# DNA methylation analysis

## Data PBAT sperm cell Scholten

There are 3 replicates for sperm cell tissue (70SC, 84SC, 87SC) from
B73. The prefix number indicates the number of sperm cells isolated by
Stefan. The libraries were made according to a single-cell
post-bisulfite adapter treatment scBS-seq ([Smallwood et al.,
2014](https://www.nature.com/articles/nmeth.3035)). Sequencing in PE
100+100 mode. The first 9 bp 5’ of the reads should be clipped. The 3’
end contains Illumina Universal Adapter (AGATCGGAAGAG based on
<https://github.com/golharam/FastQC/blob/master/Configuration/adapter_list.txt>).

The method is based on post-bisulfite adaptor tagging. This method
generates many chimeric read pairs so that it is advised to map the
read1 and 2 separately (as if single end)
(<https://sequencing.qcfail.com/articles/pbat-libraries-may-generate-chimaeric-read-pairs/>).
See also [Wu et al 2019](https://pubmed.ncbi.nlm.nih.gov/30859188/).

### Download data

PE PBAT data are available on PRJNA1077103:

``` bash
# Get sratoolkit
wget https://ftp-trace.ncbi.nlm.nih.gov/sra/sdk/3.4.1/sratoolkit.3.4.1-ubuntu64.tar.gz
tar -zxvf sratoolkit.3.4.1-ubuntu64.tar.gz

 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump --split-files SRR28009041
 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump  --split-files SRR28009045
 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump  --split-files SRR28009046
```

### Trimming

Note on adaptor trimming in trimgalore
<https://github.com/FelixKrueger/TrimGalore/blob/master/Docs/Trim_Galore_User_Guide.md>

> The auto-detection behaviour can be overruled by specifying an adapter
> sequence manually or by using –illumina, –nextera or –small_rna.
> Please note: the first 13 bp of the standard Illumina paired-end
> adapters (AGATCGGAAGAGC) recognise and removes adapter from most
> standard libraries, including the Illumina TruSeq and Sanger iTag
> adapters. This sequence is present on both sides of paired-end
> sequences, and is present in all adapters before the unique Index
> sequence occurs. So for any ‘normal’ kind of sequencing you do not
> need to specify anything but –illumina, or better yet just use the
> auto-detection.

Manual
<https://github.com/FelixKrueger/TrimGalore/blob/master/Docs/Trim_Galore_User_Guide.md>

``` bash

cd /mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/

# Install Trim Galore
curl -fsSL https://github.com/FelixKrueger/TrimGalore/archive/0.6.10.tar.gz \
  -o trim_galore.tar.gz
  
tar xvzf trim_galore.tar.gz
# Run Trim Galore

# Load trim_galore dependency
module load cutadapt/4.4

~/bin/TrimGalore-0.6.10/trim_galore --cores 4 --clip_R1 9 --clip_R2 9 \
--paired 70SC_1.fastq.gz 70SC_2.fastq.gz -o trimgalore_output 

~/bin/TrimGalore-0.6.10/trim_galore --cores 4 --clip_R1 9 --clip_R2 9 \
--paired 84SC_1.fastq.gz 84SC_2.fastq.gz -o trimgalore_output

~/bin/TrimGalore-0.6.10/trim_galore --cores 4 --clip_R1 9 --clip_R2 9 \
--paired 87SC_1.fastq.gz 87SC_2.fastq.gz -o trimgalore_output
```

Strong bias at the last nucleotide: No A present. This is probably due
to hard trimming (first base of the adapter starts by a A). Krueger
recommends hard trimming for BS-seq data due to the the 3-letter
alphabet which makes residual adapter sequences more likely to get false
call:

> This kind of aggressive trimming may be preferred where small amounts
> of adapter could have a deleterious effect on downstream analysis,
> such as for SNP detection or for detection of methylation in
> bisulphite sequencing.
> (<https://sequencing.qcfail.com/articles/read-through-adapters-can-appear-at-the-ends-of-sequencing-reads/>)

### Install cgmaptools

``` bash
module load miniforge3

# Some cgmaptools tools (e.g. mstat) require numpy < 2. 
# Create a conda env with this older numpy version
conda create -n cgmaptools python=3.9 numpy=1.26
source activate cgmaptools

pip install matplotlib

# Get tar
wget https://github.com/guoweilong/cgmaptools/archive/refs/tags/v0.1.3.tar.gz

# decompress the gzip tarball
tar -zxvf v0.1.3.tar.gz

# go to cgmaptool.1.0.0
cd cgmaptools-0.1.3

# install
# On HPC
module load gcc

sh ./install.sh

# Add to .bashrc (HPC)
export PATH=/user/zicola/u14929/bin/cgmaptools-0.1.3:$PATH
```

### Install BSseeker2

``` bash
module load miniforge3

# Create new python2 environment
conda create -n bs_seeker2 bioconda::bs-seeker2

source activate bs_seeker2
# BS-Seeker2 v2.1.7
```

Note on coverage options in `bs_seeker2-call_methylation.py`. The `-r`
option applies to the output in `.CGmap` (no C below the threshold will
be shown).

      -r READ_NO, --read-no=READ_NO
                            The least number of reads covering one site

I noticed that when setting a coverage above 1 (for instance 5 or 10),
the overall average methylation values changes drastically. I suspect
this is due to unbalanced coverage across the genome and mapping biased
toward less repetitive regions, which are likely to be less methylated.
To get a more realistic overview of the methylation across large regions
(genes, TEs, …), I therefore set a threshold of 1 (default), which
provides a inaccurate information at a cytosine level but a correct
information when thousands of cytosines are looked at.

### BSseeker2 index building

``` bash
# Create genome index
# Get B73 NAM5 genome (chromosomes and contigs)
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.fa.gz
gunzip Zm-B73-REFERENCE-NAM-5.0.fa.gz

# Keep only the 10 chromosomes
seqkit grep -n -r -p '"chr*"' Zm-B73-REFERENCE-NAM-5.0.fa > Zm_NAM5.fa

# Build BSseeker indexes
cd /home/zicola/fasta/B73_NAM5/B73_NAM5_chr_only
bs_seeker2-build.py -f Zm_NAM5.fa --aligner=bowtie2

# Path index in ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

### PBAT data handling

Special protocol for PBAT data alignment recommended by BSseeker2
(<https://github.com/BSSeeker/BSseeker2>)

``` bash
    Antisense.py -i mate_1.fq -o mate_1.anti.fq                  # convert the mate 1 to antisense sequences
    bs_seeker-align.py -i mate_1.anti.fq -o mate_1.bam ....      # align the mate 1 as single-end mode
    bs_seeker-align.py -i mate_2.fq -o mate_2.bam ....           # align the mate 2 as single-end mode
    samtools merge merge.bam mate_1.bam mate_2.bam               # merge the bam files together
    bs_seeker2-call_methylation.py -i merge.bam --rm-overlap ... # call the methylation levels
```

### Split fastq files

To accelerate mapping, split fastq files in subset of 1M reads and map
them separately.

``` bash

# Rep1
R1="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/70SC_1_val_1.fq.gz"
R2="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/70SC_2_val_2.fq.gz"

srun -p scc-cpu --cpus-per-task=8 --mem=10G --time=48:00:00 seqkit split2 -j 8 -s 1000000 -1 $R1 -2 $R2 -O subset &

# Rep2
R1="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/84SC_1_val_1.fq.gz"
R2="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/84SC_2_val_2.fq.gz"

srun -p scc-cpu --cpus-per-task=12 --mem=10G --time=48:00:00 seqkit split2 -j 12 -s 1000000 -1 $R1 -2 $R2 -O subset &

# SC_rep3
R1="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/87SC_1_val_1.fq.gz"
R2="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/87SC_2_val_2.fq.gz"

srun -p scc-cpu --cpus-per-task=8 --mem=10G --time=48:00:00 seqkit split2 -j 8 -s 1000000 -1 $R1 -2 $R2  -O subset &

mkdir mate1_anti

R1="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/70SC_1_val_1.fq.gz"
R2="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/70SC_2_val_2.fq.gz"

srun -p scc-cpu --cpus-per-task=8 --mem=10G --time=48:00:00 seqkit split2 -j 8 -s 1000000 -1 $R1 -2 $R2 -O subset &
```

### Reverse complement R1

Adjust the array value depending on the number of subset fastq files for
each replicate.

``` bash

#!/bin/bash
#
#SBATCH --job-name=Antisense.py
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=01:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-167%20

module load miniforge3
source activate bs_seeker2

fastq_file=$(find subset -type f -name "*1_val_1*fq.gz" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1,2)

if [ -e mate1_anti/$name.anti.fq ]; then
  echo "mate1_anti/$name.anti.fq already exists"
else
  Antisense.py -i $fastq_file -o mate1_anti/$name.anti.fq
fi
```

### Align R1

``` bash

#!/bin/bash
#
#SBATCH --job-name=align_R1
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=01:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-198%30

module load miniforge3
source activate bs_seeker2

fastq_file=$(find mate1_anti -type f -name "*_1_val_1*fq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o bam_files2/${name}_bsse.R1.bam
```

Example log output of `bs_seeker2-align.py`:

    [2026-04-16 08:59:50] ----------------------------------------------
    [2026-04-16 08:59:50] Number of raw reads: 1000000
    [2026-04-16 08:59:50] Number of bases in total: 89781652
    [2026-04-16 08:59:50] Number of reads are rejected because of multiple hits: 127623
    [2026-04-16 08:59:50] Number of unique-hits reads (before post-filtering): 565757
    [2026-04-16 08:59:50]    284154 FW reads mapped to Watson strand (before post-filtering)
    [2026-04-16 08:59:50]    281603 FW reads mapped to Crick strand (before post-filtering)
    [2026-04-16 08:59:50] Post-filtering 186702 uniquely aligned reads with mismatches <= 1.0
    [2026-04-16 08:59:50]     93609 FW reads mapped to Watson strand
    [2026-04-16 08:59:50]     93093 FW reads mapped to Crick strand
    [2026-04-16 08:59:50] Mappability = 18.6702%
    [2026-04-16 08:59:50] Total bases of uniquely mapped reads : 16782165
    [2026-04-16 08:59:50] ----------------------------------------------
    [2026-04-16 08:59:50] Methylated C in mapped reads
    [2026-04-16 08:59:50]  mCG  65.487%
    [2026-04-16 08:59:50]  mCHG 60.795%
    [2026-04-16 08:59:50]  mCHH 9.313%
    [2026-04-16 08:59:50] ----------------------------------------------
    [2026-04-16 08:59:50] File : mate1_anti/87SC_1_val_1.part_102.anti.fq
    [2026-04-16 08:59:50] ------------------- END --------------------

### Align R2

``` bash

#!/bin/bash
#
#SBATCH --job-name=align_R2
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=01:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-198%30

module load miniforge3
source activate bs_seeker2

fastq_file=$(find subset -type f -name "*_2_val_2*" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o bam_files2/${name}_bsse.R2.bam
```

Example log output of `bs_seeker2-align.py`:

    [2026-04-16 09:57:43] ----------------------------------------------
    [2026-04-16 09:57:43] Number of raw reads: 1000000
    [2026-04-16 09:57:43] Number of bases in total: 86452613
    [2026-04-16 09:57:43] Number of reads are rejected because of multiple hits: 127410
    [2026-04-16 09:57:43] Number of unique-hits reads (before post-filtering): 548024
    [2026-04-16 09:57:43]    273559 FW reads mapped to Watson strand (before post-filtering)
    [2026-04-16 09:57:43]    274465 FW reads mapped to Crick strand (before post-filtering)
    [2026-04-16 09:57:43] Post-filtering 147370 uniquely aligned reads with mismatches <= 1.0
    [2026-04-16 09:57:43]     73520 FW reads mapped to Watson strand
    [2026-04-16 09:57:43]     73850 FW reads mapped to Crick strand
    [2026-04-16 09:57:43] Mappability = 14.7370%
    [2026-04-16 09:57:43] Total bases of uniquely mapped reads : 12960140
    [2026-04-16 09:57:43] ----------------------------------------------
    [2026-04-16 09:57:43] Methylated C in mapped reads
    [2026-04-16 09:57:43]  mCG  66.056%
    [2026-04-16 09:57:43]  mCHG 62.307%
    [2026-04-16 09:57:43]  mCHH 10.909%
    [2026-04-16 09:57:43] ----------------------------------------------
    [2026-04-16 09:57:43] File : subset/87SC_2_val_2.part_102.fq.gz
    [2026-04-16 09:57:43] ------------------- END --------------------

### Summary mappability

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/SC_rep3/bam_files2

grep "Mappability" *R1*log | cut -d= -f2 | sort > summary_R1
grep "Mappability" *R2*log | cut -d= -f2 | sort > summary_R2

# SC_rep1
$ awk '{x+=$0}END{print x/NR}' summary_R1
17.9512
awk '{x+=$0}END{print x/NR}' summary_R2
14.1315

# SC_rep2
awk '{x+=$0}END{print x/NR}' summary_R1
19.3971
awk '{x+=$0}END{print x/NR}' summary_R2
15.4

# SC_rep3
awk '{x+=$0}END{print x/NR}' summary_R1
18.6339

awk '{x+=$0}END{print x/NR}' summary_R2
14.5134
```

R1 map at around 18% and R2 around 14%.

### Merge alignment

``` bash
module load gcc samtools

# First check if no bam is truncated 
for i in bam_files2/*bam; do samtools quickcheck $i; done

# Create a list of bam files
\ls -1 bam_files2/*.bam > bam_files2/list_bam.txt

# Merge and sort
srun -p scc-cpu --mem=12G --time=04:00:00 samtools merge -o bam_files2/merged.bam -b bam_files2/list_bam.txt && samtools sort bam_files2/merged.bam | samtools view -b -o bam_files2/merged.sorted.bam && samtools index bam_files2/merged.sorted.bam &
```

### Methylation call

``` bash

#!/bin/bash
#
#SBATCH --job-name=call_SC1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i bam_files2/merged.sorted.bam --sorted -o SC_rep1 --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2 --rm-overlap

#bs_seeker2-call_methylation.py -i bam_files2/merged.sorted.bam --sorted -o SC_rep2 --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2 --rm-overlap

#bs_seeker2-call_methylation.py -i bam_files2/merged.sorted.bam --sorted -o SC_rep3 --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2 --rm-overlap
```

### Conversion efficiency

Map reads to mitochondrial genome and estimate conversion rate (it
should be near 100% since mitochondrial genome is not methylated). SC
should normally not contain chloroplast.

#### Create index for mitochondria

``` bash
# Get mitochondrial sequence (AY506529.1, https://www.ncbi.nlm.nih.gov/nuccore/AY506529.1)

# Build BSseeker indexes
cd /user/zicola/u14929/genomes/mitochondria_B73

module load gcc miniforge3
source activate bs_seeker2

srun -p scc-cpu --time=01:00:00 --mem=10G bs_seeker2-build.py -f mitochondria.fasta --aligner=bowtie2
```

#### Map reads to mitochondria

To go faster, map all reads to solely the Mt genone, then map these
mapped reads to the whole-genome and retain only the unmapped ones,
remap to mitochondria and perform the methylation call.

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/mitochondria_mapping

#!/bin/bash
#
#SBATCH --job-name=align_mitochondria
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(find /mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/ -type f -name "*_1_val_1*" -maxdepth 1 | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g mitochondria.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse.R1.bam
```

Check estimation of methylation:

``` bash

grep "Methylated" -A 3 *bsse.R1.bam.bs_seeker2_log
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-12 15:13:41] Methylated C in mapped reads
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 15:13:41]  mCG  6.834%
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 15:13:41]  mCHG 6.274%
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 15:13:41]  mCHH 1.308%
--
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-12 14:45:24] Methylated C in mapped reads
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:45:24]  mCG  8.103%
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:45:24]  mCHG 7.463%
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:45:24]  mCHH 1.425%
--
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-12 14:49:11] Methylated C in mapped reads
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:49:11]  mCG  7.019%
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:49:11]  mCHG 6.410%
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-12 14:49:11]  mCHH 1.282%
```

#### Map mitochondrial reads to genome

Retrieve all reads mapped

``` bash

samtools view -b 70SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 70SC_1_val_1.fq_bsse.R1.fa

samtools view -b 84SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 84SC_1_val_1.fq_bsse.R1.fa

samtools view -b 87SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 87SC_1_val_1.fq_bsse.R1.fa

# Map these to the genome
```

``` r
#!/bin/bash
#
#SBATCH --job-name=align_R1
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(find . -type f -name "*fa" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse_genome.R1.bam --unmapped=${name}_bsse_unmapped.R1.bam
```

Do the methylation call only on the unmapped reads =\> real
mitochondrial reads

``` bash
 grep "Methylated" -A 3 *genome.R1.bam.bs_seeker2_log
70SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log:[2026-05-12 16:37:09] Methylated C in mapped reads
70SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:37:09]  mCG  15.938%
70SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:37:09]  mCHG 12.623%
70SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:37:09]  mCHH 1.255%
--
84SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log:[2026-05-12 16:26:00] Methylated C in mapped reads
84SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:26:00]  mCG  17.889%
84SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:26:00]  mCHG 14.357%
84SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:26:00]  mCHH 1.382%
--
87SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log:[2026-05-12 16:30:22] Methylated C in mapped reads
87SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:30:22]  mCG  16.092%
87SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:30:22]  mCHG 12.663%
87SC_1_val_1.fq_bsse_bsse_genome.R1.bam.bs_seeker2_log-[2026-05-12 16:30:22]  mCHH 1.197%
```

#### Map unmapped back to mitochondria

Know, I need to remap the unmapped reads on mitochondria

``` bash
samtools view -b 70SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 70SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa

samtools view -b 84SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 84SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa

samtools view -b 87SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 87SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa


\ls -1 *_1_val_1.fq_bsse_bsse_unmapped.R1.fa > list_unmapped_fasta.txt
```

``` bash
#!/bin/bash
#
#SBATCH --job-name=align_mitochondria
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_unmapped_fasta.txt)

name=$(basename "$fasta_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fasta_file -g mitochondria.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_mitochondria_bsse.R1.bam
```

``` bash

grep "Methylated" -A 3 *e_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log:[2026-05-13 19:04:35] Methylated C in mapped reads
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-13 19:04:35]  mCG  8.018%
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-13 19:04:35]  mCHG 7.695%
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-13 19:04:35]  mCHH 1.442%
--
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log:[2026-05-14 13:01:05] Methylated C in mapped reads
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:01:05]  mCG  9.684%
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:01:05]  mCHG 9.358%
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:01:05]  mCHH 1.533%
--
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log:[2026-05-14 13:03:02] Methylated C in mapped reads
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:03:02]  mCG  8.328%
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:03:02]  mCHG 7.959%
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse.R1.bam.bs_seeker2_log-[2026-05-14 13:03:02]  mCHH 1.417%
```

It seems methylation values are way to high.

#### Methylation call

``` bash

\ls -1 *unmapped_mitochondria_bsse.R1.bam > list_bam.txt

#!/bin/bash
#
#SBATCH --job-name=call_SC1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

bam_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_bam.txt)
name=$(echo "$bam_file" | cut -d. -f1)


bs_seeker2-call_methylation.py -i $bam_file -o ${name}_mitochondria --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/mitochondria.fasta_bowtie2 --rm-overlap
```

``` bash

source activate cgmaptools

cgmaptools mstat -i 70SC_1_val_1_mitochondria.CGmap.gz -c 1 > 70SC_1_val_1_mitochondria.CGmap.mstat.data
cgmaptools mstat -i 84SC_1_val_1_mitochondria.CGmap.gz -c 1 > 84SC_1_val_1_mitochondria.CGmap.mstat.data
cgmaptools mstat -i 87SC_1_val_1_mitochondria.CGmap.gz -c 1 > 87SC_1_val_1_mitochondria.CGmap.mstat.data

for i in *mstat.data; do
  echo ${i%%.*}
  grep -w "count_C" $i
  grep -w "mean_mC" $i
done

MethStat        context C       CG      CHG     CHH     CA      CC      CT      CH      CW
70SC_1_val_1_mitochondria
count_C         global  133389  20959   20793   91637   34162   33198   45070   112430  79232
mean_mC         global  0.0399  0.0696  0.0681  0.0267  0.0378  0.0321  0.0335  0.0344  0.0353
84SC_1_val_1_mitochondria
count_C         global  128186  20201   19996   87989   32821   31899   43265   107985  76086
mean_mC         global  0.0431  0.0829  0.0809  0.0254  0.0395  0.0327  0.0349  0.0357  0.0369
87SC_1_val_1_mitochondria
count_C         global  129110  20280   20161   88669   33115   32179   43536   108830  76651
mean_mC         global  0.0400  0.0737  0.0706  0.0253  0.0364  0.0320  0.0330  0.0337  0.0344

for i in *mstat.data; do   echo ${i%%.*};   grep -w "count_C" $i;   grep -w "mean_mC" $i; done | cut -f1-3
70SC_1_val_1_mitochondria
count_C         global  133389
mean_mC         global  0.0399
84SC_1_val_1_mitochondria
count_C         global  128186
mean_mC         global  0.0431
87SC_1_val_1_mitochondria
count_C         global  129110
mean_mC         global  0.0400
```

We have a conversion efficiency of 96% for 70SC, 95.7% for 84SC, and 96%
for 87SC.

#### Map to mitochondria without mismatch

Check if mapping without mismatch decrease the methylation values:

``` bash
#!/bin/bash
#
#SBATCH --job-name=align_mitochondria_wo_mismatch
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_unmapped_fasta.txt)

name=$(basename "$fasta_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fasta_file -g mitochondria.fasta --bt2-p 8 --aligner=bowtie2 -m 0 -o ${name}_mitochondria_bsse_no_mismatch.R1.bam
```

``` bash

grep "Methylated" -A 3 *mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log

70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log:[2026-05-18 11:08:52] Methylated C in mapped reads
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:08:52]  mCG  7.494%
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:08:52]  mCHG 7.428%
70SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:08:52]  mCHH 1.309%
--
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log:[2026-05-18 11:14:05] Methylated C in mapped reads
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:14:05]  mCG  9.181%
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:14:05]  mCHG 9.073%
84SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:14:05]  mCHH 1.389%
--
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log:[2026-05-18 11:20:47] Methylated C in mapped reads
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:20:47]  mCG  7.909%
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:20:47]  mCHG 7.733%
87SC_1_val_1.fq_bsse_bsse_unmapped_mitochondria_bsse_no_mismatch.R1.bam.bs_seeker2_log-[2026-05-18 11:20:47]  mCHH 1.284%
```

### Map to plastid

#### Create index for plastic

``` bash
# Get chloroplast sequence (KF241981.1, https://www.ncbi.nlm.nih.gov/nuccore/KF241981)

# Build BSseeker indexes
cd /user/zicola/u14929/genomes/plastid_B73

module load gcc miniforge3
source activate bs_seeker2

srun -p scc-cpu --time=01:00:00 --mem=10G bs_seeker2-build.py -f chloroplast.fasta --aligner=bowtie2
```

#### Map reads to plastid

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/plastid_mapping

#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(find /mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/others/bs_data_maize_gametes/raw_fastq/trimgalore_output/ -type f -name "*_1_val_1*.fq.gz" -maxdepth 1 | sed -n ${SLURM_ARRAY_TASK_ID}p)


name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse.R1.bam
```

``` bash

grep "Methylated" -A 3 *_bsse.R1.bam.bs_seeker2_log
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-19 17:22:22] Methylated C in mapped reads
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-19 17:22:22]  mCG  8.427%
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-19 17:22:22]  mCHG 6.980%
70SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-19 17:22:22]  mCHH 1.018%
--
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-18 13:03:06] Methylated C in mapped reads
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:03:06]  mCG  8.563%
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:03:06]  mCHG 7.175%
84SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:03:06]  mCHH 1.031%
--
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log:[2026-05-18 13:51:16] Methylated C in mapped reads
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:51:16]  mCG  8.525%
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:51:16]  mCHG 7.028%
87SC_1_val_1.fq_bsse.R1.bam.bs_seeker2_log-[2026-05-18 13:51:16]  mCHH 1.008%
```

#### Map plastid reads to genome

Retrieve all reads mapped

``` bash

samtools view -b 70SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 70SC_1_val_1.fq_bsse.R1.fa

samtools view -b 84SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 84SC_1_val_1.fq_bsse.R1.fa

samtools view -b 87SC_1_val_1.fq_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 87SC_1_val_1.fq_bsse.R1.fa

# Map these to the genome
```

``` r
#!/bin/bash
#
#SBATCH --job-name=align_R1
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(find . -type f -name "*fa" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename "$fastq_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse_genome.R1.bam --unmapped=${name}_bsse_unmapped.R1.bam
```

#### Map unmapped back to plastid

Know, I need to remap the unmapped reads on mitochondria

``` bash
samtools view -b 70SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 70SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa

samtools view -b 84SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 84SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa

samtools view -b 87SC_1_val_1.fq_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o 87SC_1_val_1.fq_bsse_bsse_unmapped.R1.fa


\ls -1 *_1_val_1.fq_bsse_bsse_unmapped.R1.fa > list_unmapped_fasta.txt
```

``` bash
#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_unmapped_fasta.txt)

name=$(basename "$fasta_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fasta_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_plastid_bsse.R1.bam
```

#### Methylation call

``` bash

\ls -1 *unmapped_plastid_bsse.R1.bam > list_bam.txt

#!/bin/bash
#
#SBATCH --job-name=call_SC1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

bam_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_bam.txt)
name=$(echo "$bam_file" | cut -d. -f1)


bs_seeker2-call_methylation.py -i $bam_file -o ${name}_plastid --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/chloroplast.fasta_bowtie2 --rm-overlap
```

``` bash

source activate cgmaptools

cgmaptools mstat -i 70SC_1_val_1_plastid.CGmap.gz -c 1 > 70SC_1_val_1_plastid.CGmap.mstat.data
cgmaptools mstat -i 84SC_1_val_1_plastid.CGmap.gz -c 1 > 84SC_1_val_1_plastid.CGmap.mstat.data
cgmaptools mstat -i 87SC_1_val_1_plastid.CGmap.gz -c 1 > 87SC_1_val_1_plastid.CGmap.mstat.data

for i in *mstat.data; do
  echo ${i%%.*}
  grep -w "count_C" $i
  grep -w "mean_mC" $i
done

70SC_1_val_1_plastid
count_C         global  20652   2977    2534    15140   5677    5071    6926    17675   12603
mean_mC         global  0.0502  0.0928  0.0898  0.0352  0.0501  0.0366  0.0418  0.0430  0.0456
84SC_1_val_1_plastid
count_C         global  19949   2870    2425    14653   5497    4866    6715    17079   12212
mean_mC         global  0.0498  0.1004  0.0926  0.0329  0.0457  0.0368  0.0411  0.0414  0.0432
87SC_1_val_1_plastid
count_C         global  19366   2798    2378    14189   5315    4753    6499    16568   11814
mean_mC         global  0.0474  0.0916  0.0863  0.0321  0.0461  0.0358  0.0378  0.0399  0.0415


for i in *mstat.data; do   echo ${i%%.*};   grep -w "count_C" $i;   grep -w "mean_mC" $i; done | cut -f1-3

70SC_1_val_1_plastid
count_C         global  20652
mean_mC         global  0.0502
84SC_1_val_1_plastid
count_C         global  19949
mean_mC         global  0.0498
87SC_1_val_1_plastid
count_C         global  19366
mean_mC         global  0.0474
```

1.  

## Data EM-seq Gent 2022

Data from [Gent et al.,
2022](https://www.ncbi.nlm.nih.gov/bioproject/PRJNA759188)

### Download data

leaf sample (PE150) EM-seq data (gent 2022 The maize gene maternal
derepression of r1 encodes a DNA glycosylase that demethylates DNA and
reduces siRNA expression in the endosperm”, The Plant Cell,
2022;34(10):3685-3701
<https://www.ncbi.nlm.nih.gov/bioproject/PRJNA759188>)

- W22 2nd leaf rep1 SRR22950187
- W22 2nd leaf rep2 SRR22950188
- B73 2nd leaf SRR22950189

``` bash
# Get sratoolkit
wget https://ftp-trace.ncbi.nlm.nih.gov/sra/sdk/3.4.1/sratoolkit.3.4.1-ubuntu64.tar.gz
tar -zxvf sratoolkit.3.4.1-ubuntu64.tar.gz

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/gent_2022/wgbs

# It seems it works on workstation but not on HPC (Failed to call external services. error message)
srun -p scc-cpu --time=14:00:00 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump fastq-dump --split-files SRR22950187 &

srun -p scc-cpu --time=14:00:00 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump fastq-dump --split-files SRR22950188 &

srun -p scc-cpu --time=14:00:00 ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump fastq-dump --split-files SRR22950189 &
# Failed to call external services.

# Split SRR22950189 (I had to download manually on https://trace.ncbi.nlm.nih.gov/Traces/?run=SRR22950189)
gunzip SRR22950189.fastq.gz

# Split R1 and R2 for SRR22950189. Install seqtk to do so
source activate bioinfo
conda install bioconda::seqtk
# v1.5

srun -p scc-cpu --time=00:30:00 seqtk seq -1 SRR22950189.fastq > SRR22950189_R1.fastq &
srun -p scc-cpu --time=00:30:00 seqtk seq -2 SRR22950189.fastq > SRR22950189_R2.fastq &

# Summary
seqkit stats *fastq
```

| file                 | avg_len | num_seqs   |
|----------------------|---------|------------|
| SRR22950187_1.fastq  | 150     | 47,888,643 |
| SRR22950187_2.fastq  | 150     | 47,888,643 |
| SRR22950188_1.fastq  | 150     | 36,592,477 |
| SRR22950188_2.fastq  | 150     | 36,592,477 |
| SRR22950189_R1.fastq | 150     | 7,850,574  |
| SRR22950189_R2.fastq | 150     | 7,850,574  |

We have between 7.8M and 48M reads for each library.

### Trimming

EM-seq trimming according to
<https://felixkrueger.github.io/Bismark/bismark/library_types/#em-seq-neb>
<https://github.com/FelixKrueger/Bismark/issues/509>

trim_galore - version 0.6.11

``` bash
cd /media/zicola/lab21/maize_pollen_analysis/data_zeng_2024/wgbs/

module load miniforge3

source activate bioinfo

srun -p scc-cpu --time=00:30:00 --mem=10G --cpus-per-task=8 trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR22950189_R1.fastq SRR22950189_R2.fastq -o trimmed &

srun -p scc-cpu --time=10:00:00 --mem=10G --cpus-per-task=8  trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR22950187_1.fastq SRR22950187_2.fastq -o trimmed &

srun -p scc-cpu --time=10:00:00 --mem=10G --cpus-per-task=8  trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR22950188_1.fastq SRR22950188_2.fastq -o trimmed &
```

### Quality control

``` bash
srun -p scc-cpu --time=00:30:00 --mem=10G --cpus-per-task=8 fastqc -t 8 *fq

multiqc .
```

### Mapping

#### SRR22950189 (2nd leaf B73)

Quite a small dataset so don’t split fastq files for mapping.

``` bash
#!/bin/bash
#
#SBATCH --job-name=my_job_SRR22950189
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=10:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-align.py -1 SRR22950189_R1_val_1.fq -2 SRR22950189_R2_val_2.fq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o SRR22950189_bspe.bam
```

``` bash
module load gcc samtools
# Sort bam
srun -p scc-cpu --time=00:40:00 samtools sort SRR22950189_bspe.bam | samtools view -b -o SRR22950189_bspe.sorted.bam &
```

#### SRR22950187 (2nd leaf W22)

``` bash
# 1M reads each => 4M lines each file
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR22950187_1_val_1.fq SRR22950187_1/subset_ &
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR22950187_2_val_2.fq SRR22950187_2/subset_ &

for i in SRR22950187_1/*; do mv $i ${i}.fastq; done
for i in SRR22950187_2/*; do mv $i ${i}.fastq; done
```

``` bash

#!/bin/bash
#
#SBATCH --job-name=my_job_SRR22950187
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-47

module load miniforge3
source activate bs_seeker2

fastq_file=$(find SRR22950187_1 -type f -name "*.fastq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1)

if [ -e ${name}_bspe.bam ]; then
  echo "${name}_bspe.bam already exists"
else
  bs_seeker2-align.py -1 SRR22950187_1/${name}.fastq -2 SRR22950187_2/${name}.fastq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o SRR22950187_bam/${name}_bspe.bam
fi
```

Mappability around 17-23%. mCG: 74%, mCHG: 58%, mCHH: 1.1%

``` bash

cd SRR22950187_bam

module load gcc samtools

# First check if no bam is truncated 
for i in *bam; do samtools quickcheck $i; done

# Create a list of bam files
\ls -1 *_bspe.bam > list_bam.txt

# Merge and sort
srun -p scc-cpu --mem=6G --time=04:00:00 samtools merge -o merged.bam -b list_bam.txt && srun -p scc-cpu --mem=6G --time=04:00:00 samtools sort merged.bam | samtools view -b -o merged.sorted.bam &
```

#### SRR22950188 (2nd leaf W22)

``` bash
# 1M reads each => 4M lines each file
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR22950188_1_val_1.fq SRR22950188_1/subset_ &
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR22950188_2_val_2.fq SRR22950188_2/subset_ &

for i in SRR22950188_1*; do mv $i ${i}.fastq; done
for i in SRR22950188_2*; do mv $i ${i}.fastq; done
```

``` bash

#!/bin/bash
#
#SBATCH --job-name=my_job_SRR22950188
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-35

module load miniforge3
source activate bs_seeker2

fastq_file=$(find SRR22950188_1 -type f -name "*.fastq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1)

if [ -e ${name}_bspe.bam ]; then
  echo "${name}_bspe.bam already exists"
else
  bs_seeker2-align.py -1 SRR22950188_1/${name}.fastq -2 SRR22950188_2/${name}.fastq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o SRR22950188_bam/${name}_bspe.bam
fi
```

``` bash

cd SRR22950188_bam

module load gcc samtools

# First check if no bam is truncated 
for i in *bam; do samtools quickcheck $i; done

# Create a list of bam files
\ls -1 *_bspe.bam > list_bam.txt

# Merge and sort
srun -p scc-cpu --mem=6G --time=04:00:00 samtools merge -o merged.bam -b list_bam.txt && srun -p scc-cpu --mem=6G --time=04:00:00 samtools sort merged.bam | samtools view -b -o merged.sorted.bam &
```

### Methylation call bs_seeker2-call_methylation.py

#### SRR22950187 (2nd leaf W22)

``` bash
#!/bin/bash
#
#SBATCH --job-name=meth_call_187
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i SRR22950187_bam/merged.sorted.bam --sorted -o SRR22950187 --rm-overlap --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

#### SRR22950188 (2nd leaf W22)

``` bash
#!/bin/bash
#
#SBATCH --job-name=bs_seeker2-call_methylation
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i SRR22950188_bam/merged.sorted.bam --sorted -o SRR22950188 --rm-overlap --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

#### SRR22950189 (2nd leaf B73)

``` bash
#!/bin/bash
#
#SBATCH --job-name=bs_seeker2-call_methylation
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i SRR22950189_bspe.sorted.bam --sorted -o SRR22950189 --rm-overlap --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

## Conversion efficiency

### Map to plastid

#### Create index for plastic

``` bash
# Get chloroplast sequence (KF241981.1, https://www.ncbi.nlm.nih.gov/nuccore/KF241981)

# Build BSseeker indexes
cd /user/zicola/u14929/genomes/plastid_B73

module load gcc miniforge3
source activate bs_seeker2

srun -p scc-cpu --time=01:00:00 --mem=10G bs_seeker2-build.py -f chloroplast.fasta --aligner=bowtie2
```

#### Map reads to plastid

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/gent_2022/wgbs/trimmed

# Map only R1 to go faster
 \ls -1 *val_1.fq > list_fastq.txt

#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=06:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_fastq.txt)

name=$(basename "$fastq_file" | cut -d. -f1)

bs_seeker2-align.py -i $fastq_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o plastid/${name}_bsse.R1.bam
```

``` bash

grep "Methylated" -A 3 *_bsse.R1.bam.bs_seeker2_log

SRR22950187_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:33:19] Methylated C in mapped reads
SRR22950187_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:33:19]  mCG  0.704%
SRR22950187_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:33:19]  mCHG 0.661%
SRR22950187_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:33:19]  mCHH 0.316%
--
SRR22950188_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:23:50] Methylated C in mapped reads
SRR22950188_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:23:50]  mCG  0.724%
SRR22950188_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:23:50]  mCHG 0.676%
SRR22950188_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:23:50]  mCHH 0.343%
--
SRR22950189_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:46:02] Methylated C in mapped reads
SRR22950189_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:46:02]  mCG  0.611%
SRR22950189_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:46:02]  mCHG 0.560%
SRR22950189_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 16:46:02]  mCHH 0.270%


grep "Mappability"  *_bsse.R1.bam.bs_seeker2_log

SRR22950187_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:33:19] Mappability = 3.5422%
SRR22950188_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:23:50] Mappability = 3.5133%
SRR22950189_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 16:46:02] Mappability = 4.4568%
```

#### Map plastid reads to genome

Retrieve all reads mapped

``` bash

samtools view -b SRR22950187_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950187_1_val_1_bsse.R1.fa

samtools view -b SRR22950188_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950188_1_val_1_bsse.R1.fa

samtools view -b SRR22950189_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950189_1_val_1_bsse.R1.fa
```

``` r
\ls -1 *fa > list_fasta.txt

#!/bin/bash
#
#SBATCH --job-name=align_R1
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_fasta.txt)

name=$(basename "$fastq_file" | cut -d. -f1)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse_genome.R1.bam --unmapped=${name}_bsse_unmapped.R1.bam
```

#### Map unmapped back to plastid

Know, I need to remap the unmapped reads on mitochondria

``` bash
samtools view -b SRR22950187_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950187_1_val_1_bsse_bsse_unmapped.R1.fa

samtools view -b SRR22950188_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950188_1_val_1_bsse_bsse_unmapped.R1.fa

samtools view -b SRR22950189_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR22950189_1_val_1_bsse_bsse_unmapped.R1.fa

\ls -1 *_1_val_1_bsse_bsse_unmapped.R1.fa > list_unmapped_fasta.txt
```

``` bash
#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_unmapped_fasta.txt)

name=$(basename "$fasta_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fasta_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_plastid_bsse.R1.bam
```

#### Methylation call

``` bash

\ls -1 *unmapped.R1_plastid_bsse.R1.bam > list_bam.txt

#!/bin/bash
#
#SBATCH --job-name=call_SC1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

bam_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_bam.txt)
name=$(echo "$bam_file" | cut -d. -f1)

bs_seeker2-call_methylation.py -i $bam_file -o ${name}_plastid --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/chloroplast.fasta_bowtie2
```

``` bash

source activate cgmaptools

cgmaptools mstat -i SRR22950187_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR22950187_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data
cgmaptools mstat -i SRR22950188_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR22950188_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data
cgmaptools mstat -i SRR22950189_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR22950189_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data

for i in *mstat.data; do
  echo ${i%%.*}
  grep -w "count_C" $i
  grep -w "mean_mC" $i
done

SRR22950187_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18338   2633    2234    13470   5141    4476    6087    15705   11228
mean_mC         global  0.0069  0.0153  0.0141  0.0041  0.0055  0.0056  0.0054  0.0055  0.0055
SRR22950188_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18018   2582    2216    13219   5024    4400    6011    15436   11035
mean_mC         global  0.0077  0.0168  0.0134  0.0050  0.0058  0.0055  0.0070  0.0062  0.0065
SRR22950189_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  16411   2324    2051    12035   4610    4005    5471    14087   10081
mean_mC         global  0.0046  0.0074  0.0062  0.0037  0.0048  0.0030  0.0043  0.0041  0.0045


for i in *mstat.data; do   echo ${i%%.*};   grep -w "count_C" $i;   grep -w "mean_mC" $i; done | cut -f1-3

SRR22950187_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18338
mean_mC         global  0.0069
SRR22950188_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18018
mean_mC         global  0.0077
SRR22950189_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  16411
mean_mC         global  0.0046
```

Conversion efficiency (1-mean_mC):

- SRR22950187 = 99.31%
- SRR22950188 = 99.23%
- SRR22950189 = 99.54%

1.  

## Data EM-seq Zeng 2024

Data from [Zeng et al.,
2024](https://www.nature.com/articles/s41467-024-52620-y)

### Download data

``` bash

wget https://ftp-trace.ncbi.nlm.nih.gov/sra/sdk/3.4.1/sratoolkit.3.4.1-ubuntu64.tar.gz
tar -zxvf sratoolkit.3.4.1-ubuntu64.tar.gz

# Download data from Zeng 2024
cd /media/zicola/lab21/maize_pollen_analysis/data_zeng_2024

# EM-seq data
SRR29434331
SRR29434332
SRR29434326

# sRNA-seq data (NEXTflex Small RNA Sequencing Kit v3)
SRR26664967
SRR26664968
SRR26664969
SRR26664970

# All data are paired-end
while read name; do
    ~/bin/sratoolkit.3.4.1-ubuntu64/bin/fastq-dump fastq-dump --split-files $name
done < SRR_Acc_List.txt
```

Details trimming for sRNA data
<https://manuals.plus/m/9ad9cfb0798b474be29bfff01374b2b825e0dc29e43307d4e380071d67b7acba.pdf>

    The 3' and 5' adapters included in this kit both contain 4 random bases that will appear
    immediately 5' and 3' to the insert in sequencing data. The presence of these random bases should
    be considered when choosing an alignment strategy. When using “end-to-end” alignment, we
    recommend processing data in the following manner:

    1. Clip the 3' adapter sequence (TGGAATTCTCGGGTGCCAAGG).
    2. Trim the first and last 4 bases from the adapter-clipped reads.
    3. Perform alignments as normal

One SRR (SRR26664970) could not be downloaded =\> small RNA-seq of
maize: wild-type pollen (SRR26664970)

Just go ahead with the WGBS data:

- SRR29434331 = Enzymatic Methyl-seq of maize pollen: intact pollen,
  rep2
- SRR29434332 = Enzymatic Methyl-seq of maize pollen: intact pollen,
  rep1
- SRR29434326 = Enzymatic Methyl-seq of maize pollen: sperm cell, rep1

### Quality control

``` bash
fastqc -t 16 *fastq

multiqc .
```

### Trimming

Trim data according to
<https://felixkrueger.github.io/Bismark/bismark/library_types/#em-seq-neb>
<https://github.com/FelixKrueger/Bismark/issues/509>

trim_galore - version 0.6.11

``` bash
cd /media/zicola/lab21/maize_pollen_analysis/data_zeng_2024/wgbs/

module load miniforge3

source activate bioinfo

trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR29434331_1.fastq SRR29434331_2.fastq -o trimmed &

trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR29434332_1.fastq SRR29434332_2.fastq -o trimmed &

trim_galore --cores 8 --clip_R1 10 --clip_R2 10 --three_prime_clip_R1 10 --three_prime_clip_R2 10 --paired SRR29434326_1.fastq SRR29434326_2.fastq -o trimmed 
```

    AUTO-DETECTING ADAPTER TYPE
    ===========================
    Attempting to auto-detect adapter type from the first 1 million sequences of the first file (>> SRR29434331_1.fastq <<)

    Found perfect matches for the following adapter sequences:
    Adapter type    Count   Sequence    Sequences analysed  Percentage
    Illumina    21609   AGATCGGAAGAGC   1000000 2.16
    smallRNA    0   TGGAATTCTCGG    1000000 0.00
    Nextera 0   CTGTCTCTTATA    1000000 0.00
    Using Illumina adapter for trimming (count: 21609). Second best hit was smallRNA (count: 0)

``` bash

# Before trimming
seqkit stats SRR29434331_1.fastq 
file                 format  type    num_seqs         sum_len  min_len  avg_len  max_len
SRR29434331_1.fastq  FASTQ   DNA   75,582,801  11,337,420,150      150      150      150

# After trimming
seqkit stats SRR29434331_1_val_1.fq
file                    format  type    num_seqs        sum_len  min_len  avg_len  max_len
SRR29434331_1_val_1.fq  FASTQ   DNA   75,382,923  9,684,037,503       20    128.5      130
```

### Mapping bs_seeker2-align.py

Parallelized on HPC to go faster by splitting fastq files in 1M reads.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/zeng_2024/wgbs

mkdir SRR29434331_1
mkdir SRR29434331_2

mkdir SRR29434332_1
mkdir SRR29434332_2

mkdir SRR29434326_1
mkdir SRR29434326_2

# 1M reads each => 4M lines each file
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434331_1_val_1.fq SRR29434331_1/subset_ &
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434331_2_val_2.fq SRR29434331_2/subset_ &

srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434332_1_val_1.fq SRR29434332_1/subset_ &
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434332_2_val_2.fq SRR29434332_2/subset_ &

srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434326_1_val_1.fq SRR29434326_1/subset_ &
srun -p scc-cpu --time=04:00:00 split -d -a 4 -l 4000000 SRR29434326_2_val_2.fq SRR29434326_2/subset_ &

# Add extension
for i in subset_*; do mv $i ${i}.fastq; done
# Or 
for f in subset_*; do mv "$f" "$f.fastq"; done
```

#### SRR29434326 (SC_Zeng)

``` bash

mkdir bam_files_SRR29434326

#!/bin/bash
#
#SBATCH --job-name=my_job_SRR29434326
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-57%20

module load miniforge3
source activate bs_seeker2

fastq_file=$(find SRR29434326_1 -type f -name "*fastq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1)

if [ -e bam_files_SRR29434326/${name}_bsse.bam ]; then
  echo "bam_files_SRR29434326/${name}_bsse.bam already exists"
else
  bs_seeker2-align.py -1 SRR29434326_1/${name}.fastq -2 SRR29434326_2/${name}.fastq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o bam_files_SRR29434326/${name}_bsse.bam
fi
```

#### SRR29434331 (pollen_rep1)

``` bash

mkdir bam_files_SRR29434331

#!/bin/bash
#
#SBATCH --job-name=my_job_SRR29434331
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-76%20

module load miniforge3
source activate bs_seeker2

fastq_file=$(find SRR29434331_1 -type f -name "*fastq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1)

if [ -e bam_files_SRR29434331/${name}_bsse.bam ]; then
  echo "bam_files_SRR29434331/${name}_bsse.bam already exists"
else
  bs_seeker2-align.py -1 SRR29434331_1/${name}.fastq -2 SRR29434331_2/${name}.fastq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o bam_files_SRR29434331/${name}_bsse.bam
fi
```

#### SRR29434332 (pollen_rep2)

``` bash

mkdir bam_files_SRR29434332

#!/bin/bash
#
#SBATCH --job-name=my_job_SRR29434332
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-74%20

module load miniforge3
source activate bs_seeker2

fastq_file=$(find SRR29434332_1 -type f -name "*fastq" | sed -n ${SLURM_ARRAY_TASK_ID}p)

name=$(basename $fastq_file | cut -d. -f1)

if [ -e bam_files_SRR29434332/${name}_bsse.bam ]; then
  echo "bam_files_SRR29434332/${name}_bsse.bam already exists"
else
  bs_seeker2-align.py -1 SRR29434332_1/${name}.fastq -2 SRR29434332_2/${name}.fastq --bt2-p 8 -g Zm_NAM5.fa --aligner=bowtie2 -m 1 -o bam_files_SRR29434332/${name}_bsse.bam
fi
```

Example of mapping output

    [2026-04-10 14:58:32] --------------------------------
    [2026-04-10 14:58:32] Number of raw BS-read pairs: 1000000
    [2026-04-10 14:58:32] Number of bases in total: 254936270
    [2026-04-10 14:58:32] Number of reads rejected because of multiple hits: 125190
    [2026-04-10 14:58:32] Number of unique-hits reads (before post-filtering): 644064

    [2026-04-10 14:58:32]    320974 FW-RC pairs mapped to Watson strand (before post-filtering)
    [2026-04-10 14:58:32]    323090 FW-RC pairs mapped to Crick strand (before post-filtering)
    [2026-04-10 14:58:32]   256780 uniquely aligned pairs, where each end has mismatches <= 1.0
    [2026-04-10 14:58:32]    127856 FW-RC pairs mapped to Watson strand
    [2026-04-10 14:58:32]    128924 FW-RC pairs mapped to Crick strand
    [2026-04-10 14:58:32] Mappability = 25.6780%
    [2026-04-10 14:58:32] Total bases of uniquely mapped reads : 65786465
    [2026-04-10 14:58:32] Unmapped read pairs: 743220

    [2026-04-10 14:58:32] --------------------------------
    [2026-04-10 14:58:32] Methylated C in mapped reads
    [2026-04-10 14:58:32]  mCG  85.736%
    [2026-04-10 14:58:32]  mCHG 72.846%
    [2026-04-10 14:58:32]  mCHH 10.230%
    [2026-04-10 14:58:32] --------------------------------
    [2026-04-10 14:58:32] Files : SRR29434332_1/subset_0065.fastq and SRR29434332_2/subset_0065.fastq
    [2026-04-10 14:58:32] ------------------- END ----------------------

### Merge and sort bam files

Merge bam files after mapping

``` bash
module load gcc samtools

# First check if no bam is truncated 
for i in *bam; do samtools quickcheck $i; done

# Create a list of bam files
\ls -1 *_bsse.bam > list_bam.txt

# Merge and sort
srun -p scc-cpu --mem=6G --time=04:00:00 samtools merge -o merged.bam -b list_bam.txt && samtools sort merged.bam | samtools view -b -o merged.sorted.bam && samtools index merged.sorted.bam &
```

### Methylation call bs_seeker2-call_methylation.py

#### SRR29434326 (SC_Zeng)

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/zeng_2024/wgbs/bam_files_SRR29434331

#!/bin/bash
#
#SBATCH --job-name=call_SC_zeng
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i merged.sorted.bam --sorted --rm-overlap -o SC_zeng --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

#### SRR29434331 (pollen_rep1)

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/zeng_2024/wgbs/bam_files_SRR29434331

#!/bin/bash
#
#SBATCH --job-name=call_pollen_rep1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i merged.sorted.bam --sorted --rm-overlap -o pollen_rep1 --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

#### SRR29434332 (pollen_rep2)

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/zeng_2024/wgbs/bam_files_SRR29434332

#!/bin/bash
#
#SBATCH --job-name=call_pollen_rep2
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de

module load miniforge3
source activate bs_seeker2

bs_seeker2-call_methylation.py -i merged.sorted.bam --sorted --rm-overlap -o pollen_rep2 --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/Zm_NAM5.fa_bowtie2
```

## Conversion efficiency

### Map to plastid

#### Create index for plastic

``` bash
# Get chloroplast sequence (KF241981.1, https://www.ncbi.nlm.nih.gov/nuccore/KF241981)

# Build BSseeker indexes
cd /user/zicola/u14929/genomes/plastid_B73

module load gcc miniforge3
source activate bs_seeker2

srun -p scc-cpu --time=01:00:00 --mem=10G bs_seeker2-build.py -f chloroplast.fasta --aligner=bowtie2
```

#### Map reads to plastid

``` bash

# Map only R1 to go faster
 \ls -1 *val_1.fq > list_fastq.txt

#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_fastq.txt)

name=$(basename "$fastq_file" | cut -d. -f1)

bs_seeker2-align.py -i $fastq_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o plastid/${name}_bsse.R1.bam
```

``` bash

grep "Methylated" -A 3 *_bsse.R1.bam.bs_seeker2_log

SRR29434326_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 11:30:53] Methylated C in mapped reads
SRR29434326_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 11:30:53]  mCG  35.994%
SRR29434326_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 11:30:53]  mCHG 29.127%
SRR29434326_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 11:30:53]  mCHH 2.634%
--
SRR29434331_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 12:19:19] Methylated C in mapped reads
SRR29434331_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:19]  mCG  1.734%
SRR29434331_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:19]  mCHG 1.843%
SRR29434331_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:19]  mCHH 0.849%
--
SRR29434332_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 12:19:22] Methylated C in mapped reads
SRR29434332_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:22]  mCG  1.637%
SRR29434332_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:22]  mCHG 1.679%
SRR29434332_1_val_1_bsse.R1.bam.bs_seeker2_log-[2026-05-22 12:19:22]  mCHH 0.793%

grep "Mappability"  *_bsse.R1.bam.bs_seeker2_log
SRR29434326_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 11:30:53] Mappability = 0.1724%
SRR29434331_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 12:19:19] Mappability = 1.1642%
SRR29434332_1_val_1_bsse.R1.bam.bs_seeker2_log:[2026-05-22 12:19:22] Mappability = 1.2420%
```

Methylation values for SC are very high! maybe they had poor conversion
and that is why they did not use sample in their paper? Why would they
upload it on NCBI though?

#### Map plastid reads to genome

Retrieve all reads mapped

``` bash

samtools view -b SRR29434326_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434326_1_val_1_bsse.R1.fa

samtools view -b SRR29434331_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434331_1_val_1_bsse.R1.fa

samtools view -b SRR29434332_1_val_1_bsse.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434332_1_val_1_bsse.R1.fa
```

``` r
\ls -1 *fa > list_fasta.txt

#!/bin/bash
#
#SBATCH --job-name=align_R1
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fastq_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_fasta.txt)

name=$(basename "$fastq_file" | cut -d. -f1)

bs_seeker2-align.py -i $fastq_file -g Zm_NAM5.fa --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_bsse_genome.R1.bam --unmapped=${name}_bsse_unmapped.R1.bam
```

#### Map unmapped back to plastid

Know, I need to remap the unmapped reads on mitochondria

``` bash
samtools view -b SRR29434326_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434326_1_val_1_bsse_bsse_unmapped.R1.fa

samtools view -b SRR29434331_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434331_1_val_1_bsse_bsse_unmapped.R1.fa

samtools view -b SRR29434332_1_val_1_bsse_bsse_unmapped.R1.bam | samtools bam2fq | \
seqkit fq2fa - -o SRR29434332_1_val_1_bsse_bsse_unmapped.R1.fa

\ls -1 *_1_val_1_bsse_bsse_unmapped.R1.fa > list_unmapped_fasta.txt
```

``` bash
#!/bin/bash
#
#SBATCH --job-name=align_plastid
#SBATCH --partition=scc-cpu
#SBATCH --mem=15G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=16
#SBATCH --output=log/%x.%A.%a.out
#SBATCH --error=log/%x.%A.%a.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_unmapped_fasta.txt)

name=$(basename "$fasta_file" | cut -d. -f1,2)

bs_seeker2-align.py -i $fasta_file -g chloroplast.fasta --bt2-p 8 --aligner=bowtie2 -m 1 -o ${name}_plastid_bsse.R1.bam
```

#### Methylation call

``` bash

\ls -1 *unmapped.R1_plastid_bsse.R1.bam > list_bam.txt

#!/bin/bash
#
#SBATCH --job-name=call_SC1
#SBATCH --partition=scc-cpu
#SBATCH --mem=1G
#SBATCH --time=48:00:00
#SBATCH --cpus-per-task=1
#SBATCH --output=log/%x.%j.out
#SBATCH --error=log/%x.%j.err
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-3

module load miniforge3
source activate bs_seeker2

bam_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_bam.txt)
name=$(echo "$bam_file" | cut -d. -f1)

bs_seeker2-call_methylation.py -i $bam_file -o ${name}_plastid --db ~/.conda/envs/bs_seeker2/bin/bs_utils/reference_genomes/chloroplast.fasta_bowtie2
```

``` bash

source activate cgmaptools

cgmaptools mstat -i SRR29434326_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR29434326_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data
cgmaptools mstat -i SRR29434331_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR29434331_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data
cgmaptools mstat -i SRR29434332_1_val_1_bsse_bsse_unmapped_plastid.CGmap.gz -c 1 > SRR29434332_1_val_1_bsse_bsse_unmapped_plastid.CGmap.mstat.data

for i in *mstat.data; do
  echo ${i%%.*}
  grep -w "count_C" $i
  grep -w "mean_mC" $i
done

SRR29434326_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  12201   1691    1506    9003    3348    3010    4151    10510   7499
mean_mC         global  0.1167  0.4038  0.3455  0.0245  0.0830  0.0602  0.0679  0.0705  0.0746
SRR29434331_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18969   2692    2325    13951   5288    4645    6343    16277   11631
mean_mC         global  0.0138  0.0242  0.0233  0.0102  0.0115  0.0121  0.0126  0.0121  0.0121
SRR29434332_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  19125   2729    2325    14070   5303    4646    6446    16396   11749
mean_mC         global  0.0144  0.0273  0.0239  0.0103  0.0116  0.0114  0.0134  0.0123  0.0126

for i in *mstat.data; do   echo ${i%%.*};   grep -w "count_C" $i;   grep -w "mean_mC" $i; done | cut -f1-3

SRR29434326_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  12201
mean_mC         global  0.1167
SRR29434331_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  18969
mean_mC         global  0.0138
SRR29434332_1_val_1_bsse_bsse_unmapped_plastid
count_C         global  19125
mean_mC         global  0.0144
```

Conversion efficiency (1-mean_mC):

- SRR29434326 = 88.33%
- SRR29434331 = 98.62%
- SRR29434332 = 98.56%

SRR29434326 still has 11,6% methylated Cs, which is indicative of
incomplete conversion or something weird happening in plastid. I can’t
use this sample for the analysis.

1.  

## Summary DNA methylation data all projects

`-c COVERAGE           The minimum coverage for site selection [Default: 10]`.
Use `-c 1` to avoid artifacts coming from lower sequencing depth.

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_meth

find /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/ -name "*.CGmap.gz" > list_files.txt

while read i; do
  srun -p scc-cpu --time=01:00:00 cgmaptools mstat -i $i -c 1 > mstat_summaries/$(basename $i).cov1.mstat.data &
done < list_files.txt

# Gather C count and average methylation
for i in *cov1*data; do
  echo ${i%%.*}
  grep -w "mean_mC" $i
done

for i in *cov1*data; do
  echo ${i%%.*}
  grep -w "count_C" $i
  grep -w "mean_mC" $i
done
```

Weighted methylation levels (-r 1 and -c 1)

| tissue        | CG    | CHG   | CHH   |
|---------------|-------|-------|-------|
| leaf_W22_rep1 | 79.9% | 63.2% | 1.3%  |
| leaf_W22_rep2 | 80.4% | 63.2% | 1.3%  |
| leaf_B73      | 81.1% | 64.2% | 1.2%  |
| pollen_rep1   | 89.2% | 77.1% | 10.3% |
| pollen_rep2   | 88.5% | 75.7% | 10.1% |
| SC_zeng       | 88.6% | 74.2% | 4.6%  |
| SC_rep1       | 78.7% | 71.1% | 9.2%  |
| SC_rep2       | 78.2% | 70.7% | 8.5%  |
| SC_rep3       | 77.7% | 70.0% | 8.5%  |

Cytosines covered (-r 1 and -c 1)

| tissue        | CG         | CHG        | CHH         |
|---------------|------------|------------|-------------|
| leaf_W22_rep1 | 44,755,439 | 43,098,492 | 193,560,318 |
| leaf_W22_rep2 | 35,071,877 | 33,734,251 | 151,071,744 |
| leaf_B73      | 26,149,005 | 24,455,138 | 106,545,844 |
| pollen_rep1   | 70,642,567 | 65,134,375 | 273,673,838 |
| pollen_rep2   | 68,295,751 | 63,103,261 | 265,468,586 |
| SC_zeng       | 55,073,784 | 49,977,207 | 202,418,090 |
| SC_rep1       | 63,969,173 | 58,499,039 | 235,058,922 |
| SC_rep2       | 59,546,240 | 54,634,138 | 219,588,450 |
| SC_rep3       | 59,598,144 | 54,566,526 | 219,613,281 |

Values of replicates are close. SC_Zeng differs from our SC data for mCG
(10% more meth), mCHG (4% more), and mCHH (4% less). Since SC_zeng shows
high methylation at plastid, the higher methylation level is probably
due to partial enzymatic conversions of umethylated cytosines into
thymines.

1.  

## Methylation at genes mapped by sRNAs that are in vesicle-SC intersect vs these that are not in the intersect

- Retrieve sRNAs in intersect and those exclusive to vesicles
- Map the two to bowtie index of genes
- Recover geneID for each subset
- Generate cgmaptools methylation for the two subsets of genes

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")
df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")
df_RPM_long_PC_genes <- readRDS("data/unitas/unitas_output_4M/df_RPM_long_PC_genes.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_PC_genes_24nt <- lapply(list_unique_sRNAs_24nt, function(x) x[x %in% df_RPM_long_PC_genes$sequence])

# Get rid of MPG-mapped sRNAs
list_unique_sRNAs_PC_genes_24nt_wo_MPGs <- lapply(list_unique_sRNAs_PC_genes_24nt, function(x) x[!x %in% df_RPM_long_MPGs$sequence])

list_unique_sRNAs_PC_genes_24nt <- list_unique_sRNAs_PC_genes_24nt_wo_MPGs


# Recover sRNAs overlapping with SC
list_SC <- list_unique_sRNAs_PC_genes_24nt$SC

list_vesicles <- list_unique_sRNAs_PC_genes_24nt[c(1,2,3,4,5,7)]

# Get only SC intersect
list_vesicles_intersect_SC <- lapply(list_vesicles, function(x) intersect(x, list_SC))

# Get only unique to vesicles (not in SC)
list_vesicles_not_intersect_SC <- lapply(list_vesicles, function(x) setdiff(x, list_SC))

# Export as fasta file
make_fasta(vector_sequence = list_vesicles_intersect_SC$F5, path_output = "data/F5_vesicles_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_intersect_SC$F6, path_output = "data/F6_vesicles_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_intersect_SC$F7, path_output = "data/F7_vesicles_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_intersect_SC$F8, path_output = "data/F8_vesicles_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_intersect_SC$F9, path_output = "data/F9_vesicles_intersect_SC_24nt.fa")

# Export as fasta file
make_fasta(vector_sequence = list_vesicles_not_intersect_SC$F5, path_output = "data/F5_vesicles_not_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_not_intersect_SC$F6, path_output = "data/F6_vesicles_not_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_not_intersect_SC$F7, path_output = "data/F7_vesicles_not_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_not_intersect_SC$F8, path_output = "data/F8_vesicles_not_intersect_SC_24nt.fa")
make_fasta(vector_sequence = list_vesicles_not_intersect_SC$F9, path_output = "data/F9_vesicles_not_intersect_SC_24nt.fa")
```

### Expression levels of intersect and non-intersect sRNAs

``` r
# Calculate average RPM values per sRNAs
df_RPM_cleaned <- readRDS("data/df_RPM_sRNA_merged_rep_wo_tRF_rRFs.Rds")

for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  sRNA <- list_vesicles_intersect_SC[[i]]
  df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA,]
  print(sum(df_RPM_cleaned[,i])/length(sRNA))
}


for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  sRNA <- list_vesicles_not_intersect_SC[[i]]
  df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA,]
  print(sum(df_RPM_cleaned[,i])/length(sRNA))
}


sRNA_intersect <- unique(unlist(list_vesicles_intersect_SC))
# 3138

idx <- list_unique_sRNAs_PC_genes_24nt$SC %in% sRNA_intersect

sRNA_not_intersect <- list_unique_sRNAs_PC_genes_24nt$SC[!idx]
# 3000

# length(list_unique_sRNAs_PC_genes_24nt$SC)
#[1] 6138


df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA_intersect,]
print(sum(df_RPM_cleaned[, "SC"])/length(sRNA_intersect))
# 154.7724

df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA_not_intersect,]
print(sum(df_RPM_cleaned[, "SC"])/length(sRNA_not_intersect))
# 161.8919
```

Look at the expression in pollen

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  sRNA <- list_vesicles_intersect_SC[[i]]
  df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA,]
  print(sum(df_RPM_cleaned[,"pollen"])/length(sRNA))
}


for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  sRNA <- list_vesicles_not_intersect_SC[[i]]
  df_RPM_cleaned_sub <- df_RPM_cleaned[sRNA,]
  print(sum(df_RPM_cleaned[,"pollen"])/length(sRNA))
}
```

### Mapping

``` bash

mkdir /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_intersect_SC


seqkit stats *fa
processed files:  5 / 5 [======================================] ETA: 0s. done
file                              format  type  num_seqs  sum_len  min_len  avg_len  max_len
F5_vesicles_intersect_SC_24nt.fa  FASTA   DNA      1,847   44,328       24       24       24
F6_vesicles_intersect_SC_24nt.fa  FASTA   DNA      1,452   34,848       24       24       24
F7_vesicles_intersect_SC_24nt.fa  FASTA   DNA      1,277   30,648       24       24       24
F8_vesicles_intersect_SC_24nt.fa  FASTA   DNA      1,091   26,184       24       24       24
F9_vesicles_intersect_SC_24nt.fa  FASTA   DNA        700   16,800       24       24       24

# Map to genes
module load bowtie samtools

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_genes/B73_NAM5_genes"

for i in *fa; do
  bowtie -a -S -l 24 -n 0 -x $index --threads 8 -f $i | samtools view -F 4 -b -o ${i%%.*}.bam -
done

for i in *bam; do
samtools view $i | cut -f3 | sort | uniq > ${i%%.*}.geneID
done

wc -l *geneID
  3619 F5_vesicles_intersect_SC_24nt.geneID
  2990 F6_vesicles_intersect_SC_24nt.geneID
  2613 F7_vesicles_intersect_SC_24nt.geneID
  2057 F8_vesicles_intersect_SC_24nt.geneID
  1707 F9_vesicles_intersect_SC_24nt.geneID

mkdir /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_not_intersect_SC

seqkit stats *not*fa
processed files:  5 / 5 [======================================] ETA: 0s. done
file                                  format  type  num_seqs    sum_len  min_len  avg_len  max_len
F5_vesicles_not_intersect_SC_24nt.fa  FASTA   DNA     45,625  1,095,000       24       24       24
F6_vesicles_not_intersect_SC_24nt.fa  FASTA   DNA     23,044    553,056       24       24       24
F7_vesicles_not_intersect_SC_24nt.fa  FASTA   DNA     19,604    470,496       24       24       24
F8_vesicles_not_intersect_SC_24nt.fa  FASTA   DNA     14,759    354,216       24       24       24
F9_vesicles_not_intersect_SC_24nt.fa  FASTA   DNA      7,793    187,032       24       24       24

# Map to genes
module load bowtie samtools

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_genes/B73_NAM5_genes"
for i in *fa; do
  bowtie -a -S -l 24 -n 0 -x $index --threads 8 -f $i | samtools view -F 4 -b -o ${i%%.*}.bam -
done

for i in *bam; do
samtools view $i | cut -f3 | sort | uniq > ${i%%.*}.geneID
done

wc -l *geneID
 14201 F5_vesicles_not_intersect_SC_24nt.geneID
 10220 F6_vesicles_not_intersect_SC_24nt.geneID
  8901 F7_vesicles_not_intersect_SC_24nt.geneID
  7861 F8_vesicles_not_intersect_SC_24nt.geneID
  5311 F9_vesicles_not_intersect_SC_24nt.geneID
```

### Intersect genes (4118 genes)

Recover gene coordinates for all these genes, merge genes across
vesicles

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_intersect_SC

cat *geneID | sort | uniq > merged.geneID

wc -l merged.geneID
4118 merged.geneID

bed_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs/genes1.bed"

grep -w -f merged.geneID $bed_genes | cut -f1-5 | sort | uniq > PC_genes_sRNA_intersect_SC_24nt.bed

cut -f1-4 PC_genes_sRNA_intersect_SC_24nt.bed > PC_genes_sRNA_intersect_SC_24nt.clean.bed

source activate cgmaptools

cgmaptools bed2fragreg -i PC_genes_sRNA_intersect_SC_24nt.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PC_genes_sRNA_intersect_SC_24nt.frag.3kb.bed

source activate cgmaptools

frag_file="PC_genes_sRNA_intersect_SC_24nt.frag.3kb.bed"
out_folder="PC_genes_sRNA_intersect_SC_24nt"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done


\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PC_genes_sRNA_intersect_SC_24nt"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Intersect only genes (33)

Copy paste the 33 gene ID in merged.geneID

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_intersect_SC_only

bed_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs/genes1.bed"

grep -w -f merged.geneID $bed_genes | cut -f1-5 | sort | uniq > PC_genes_sRNA_intersect_SC_24nt.bed

cut -f1-4 PC_genes_sRNA_intersect_SC_24nt.bed > PC_genes_sRNA_intersect_SC_24nt.clean.bed

source activate cgmaptools

cgmaptools bed2fragreg -i PC_genes_sRNA_intersect_SC_24nt.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PC_genes_sRNA_intersect_SC_24nt_only.frag.3kb.bed

source activate cgmaptools

frag_file="PC_genes_sRNA_intersect_SC_24nt_only.frag.3kb.bed"
out_folder="PC_genes_sRNA_intersect_SC_only_24nt"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done


\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PC_genes_sRNA_intersect_SC_only_24nt"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Not intersect genes (16901)

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_not_intersect_SC

cat *geneID | sort | uniq > merged.geneID

wc -l merged.geneID
16901 merged.geneID

bed_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs/genes1.bed"

grep -w -f merged.geneID $bed_genes | cut -f1-5 | sort | uniq > PC_genes_sRNA_not_intersect_SC_24nt.bed

cut -f1-4 PC_genes_sRNA_not_intersect_SC_24nt.bed > PC_genes_sRNA_not_intersect_SC_24nt.clean.bed

source activate cgmaptools


cgmaptools bed2fragreg -i PC_genes_sRNA_not_intersect_SC_24nt.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PC_genes_sRNA_not_intersect_SC_24nt.frag.3kb.bed &

source activate cgmaptools

frag_file="PC_genes_sRNA_not_intersect_SC_24nt.frag.3kb.bed"
out_folder="PC_genes_sRNA_not_intersect_SC_24nt"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PC_genes_sRNA_not_intersect_SC_24nt"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Not intersect genes only (12816)

``` bash
/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_not_intersect_SC_only


intersect="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_intersect_SC/merged.geneID"

not_intersect="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_not_intersect_SC/merged.geneID"

wc -l $intersect
4118 /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_intersect_SC/merged.geneID

wc -l $not_intersect
16901 /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/PC_genes_sRNA_not_intersect_SC/merged.geneID


comm -23 $not_intersect $intersect | wc -l
12816

comm -23 $not_intersect $intersect > merged.geneID


bed_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs/genes1.bed"

grep -w -f merged.geneID $bed_genes | cut -f1-5 | sort | uniq > PC_genes_sRNA_not_intersect_only_SC_24nt.bed

cut -f1-4 PC_genes_sRNA_not_intersect_only_SC_24nt.bed > PC_genes_sRNA_not_intersect_only_SC_24nt.clean.bed

source activate cgmaptools


cgmaptools bed2fragreg -i PC_genes_sRNA_not_intersect_only_SC_24nt.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PC_genes_sRNA_not_intersect_only_SC_24nt.frag.3kb.bed

source activate cgmaptools

frag_file="PC_genes_sRNA_not_intersect_only_SC_24nt.frag.3kb.bed"
out_folder="PC_genes_sRNA_not_intersect_SC_only_24nt"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PC_genes_sRNA_not_intersect_SC_only_24nt"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Overlap

``` r
not_intersect_geneID <- read.table("data/cgmaptools_data/PC_genes/not_intersect/merged.geneID", quote="\"", comment.char="")

intersect_geneID <- read.table("data/cgmaptools_data/PC_genes/intersect/merged.geneID", quote="\"", comment.char="")

length(intersect(not_intersect_geneID$V1, intersect_geneID$V1))
# 4085

# 4085/4118 genes in the intersect group are also in the no-intersect group. That would makke only 33 genes unique to the intersect group

unique_intersect_geneID <- setdiff(intersect_geneID$V1, not_intersect_geneID$V1)


# Check if MPGs are in the lot (should not be)
MPGs <- read.table("data/MPG_55_genes_Zeng_2024.txt")

length(intersect(not_intersect_geneID$V1, MPGs$V1))
# 0
length(intersect(intersect_geneID$V1, MPGs$V1))
# 0
```

``` r
genes  <- list(not_intersect=not_intersect_geneID$V1, intersect=intersect_geneID$V1)

ggvenn(
  genes, 
  fill_color = c("#1d91c0","#fec44f"),
  stroke_size = 0.5, set_name_size = 4
  )
```

### Methylation difference at gene body

### Test for differential methylation at PC-genes

### Import cgmaptools files

Import mfg files in R

``` r
SC_rep1_mCG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep1.CG.mfg", header = T, row.names = 1)
SC_rep1_mCHG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep1.CHG.mfg", header = T, row.names = 1)
SC_rep1_mCHH <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep1.CHH.mfg", header = T, row.names = 1)

SC_rep1_intersect <- list(mCG=SC_rep1_mCG, mCHG=SC_rep1_mCHG, mCHH=SC_rep1_mCHH)

SC_rep2_mCG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep2.CG.mfg", header = T, row.names = 1)
SC_rep2_mCHG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep2.CHG.mfg", header = T, row.names = 1)
SC_rep2_mCHH <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep2.CHH.mfg", header = T, row.names = 1)

SC_rep2_intersect <- list(mCG=SC_rep2_mCG, mCHG=SC_rep2_mCHG, mCHH=SC_rep2_mCHH)

SC_rep3_mCG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep3.CG.mfg", header = T, row.names = 1)
SC_rep3_mCHG <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep3.CHG.mfg", header = T, row.names = 1)
SC_rep3_mCHH <- read.table("data/cgmaptools_data/PC_genes/intersect/SC_rep3.CHH.mfg", header = T, row.names = 1)

SC_rep3_intersect <- list(mCG=SC_rep3_mCG, mCHG=SC_rep3_mCHG, mCHH=SC_rep3_mCHH)

SC_rep1_mCG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep1.CG.mfg", header = T, row.names = 1)
SC_rep1_mCHG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep1.CHG.mfg", header = T, row.names = 1)
SC_rep1_mCHH <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep1.CHH.mfg", header = T, row.names = 1)

SC_rep1_not_intersect <- list(mCG=SC_rep1_mCG, mCHG=SC_rep1_mCHG, mCHH=SC_rep1_mCHH)

SC_rep2_mCG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep2.CG.mfg", header = T, row.names = 1)
SC_rep2_mCHG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep2.CHG.mfg", header = T, row.names = 1)
SC_rep2_mCHH <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep2.CHH.mfg", header = T, row.names = 1)

SC_rep2_not_intersect <- list(mCG=SC_rep2_mCG, mCHG=SC_rep2_mCHG, mCHH=SC_rep2_mCHH)

SC_rep3_mCG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep3.CG.mfg", header = T, row.names = 1)
SC_rep3_mCHG <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep3.CHG.mfg", header = T, row.names = 1)
SC_rep3_mCHH <- read.table("data/cgmaptools_data/PC_genes/not_intersect/SC_rep3.CHH.mfg", header = T, row.names = 1)

SC_rep3_not_intersect <- list(mCG=SC_rep3_mCG, mCHG=SC_rep3_mCHG, mCHH=SC_rep3_mCHH)

list_methylation_SC <- list(SC_rep1_intersect=SC_rep1_intersect, SC_rep2_intersect=SC_rep2_intersect, SC_rep3_intersect=SC_rep3_intersect, SC_rep1_not_intersect=SC_rep1_not_intersect, SC_rep2_not_intersect=SC_rep2_not_intersect, SC_rep3_not_intersect=SC_rep3_not_intersect)
```

#### mCG

We need to sum the 30 bins (R1-R30)

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_intersect","SC_intersect","SC_intersect",
                        "SC_not_intersect","SC_not_intersect","SC_not_intersect"))
)

df$meth <- df$methylated/df$total

plot(df$meth*100~df$condition, ylab = "% methylation", xlab="Category",
     main="CG methylation levels at PC-genes")

tapply(df$meth, df$condition, summary)
# 17% difference
```

![](images/mCG_PC_genes.png)

``` r
model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                              Estimate Std. Error t value Pr(>|t|)    
    (Intercept)                0.48390    0.02340   20.68 3.23e-05 ***
    conditionSC_not_intersect -0.69009    0.02735  -25.23 1.47e-05 ***
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 774.575)

        Null deviance: 507666.3  on 5  degrees of freedom
    Residual deviance:   3098.5  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_intersect","SC_intersect","SC_intersect",
                        "SC_not_intersect","SC_not_intersect","SC_not_intersect"))
)

df$meth <- df$methylated/df$total

plot(df$meth*100~df$condition, ylab = "% methylation", xlab="Category",
     main="CHG methylation levels at PC-genes")

tapply(df$meth, df$condition, summary)
# 14.88% difference
```

![](images/mCHG_PC_genes.png)

``` r
model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                              Estimate Std. Error t value Pr(>|t|)    
    (Intercept)               -0.35795    0.02327  -15.38 0.000104 ***
    conditionSC_not_intersect -0.67953    0.02826  -24.04 1.77e-05 ***
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 806.1189)

        Null deviance: 462354.3  on 5  degrees of freedom
    Residual deviance:   3226.1  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHH

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHH["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHH["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_intersect","SC_intersect","SC_intersect",
                        "SC_not_intersect","SC_not_intersect","SC_not_intersect"))
)

df$meth <- df$methylated/df$total

plot(df$meth*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


tapply(df$meth, df$condition, summary)
# 1.4% difference
```

![](images/mCHH_PC_genes.png)

``` r
model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                              Estimate Std. Error t value Pr(>|t|)    
    (Intercept)               -2.67270    0.03281  -81.47 1.36e-07 ***
    conditionSC_not_intersect -0.26416    0.04039   -6.54  0.00282 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 1416.901)

        Null deviance: 64669.5  on 5  degrees of freedom
    Residual deviance:  5627.9  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

1.  

# MPG analysis

## MPG identification

### Retrieve MPG coordinates in B73 NAM5

55 IDs for methylated pollen genes (MPGs) found in supp table
41467_2024_52620_MOESM4_ESM.xlsx, spreadsheet “candidate DNG target
genes”, column A (gene ID). Gene ID in
(MPG_55_genes_Zeng_2024.txt)\[data/MPG_55_genes_Zeng_2024.txt\]

Get them back from the annotated gff of B73 NAM5 to get coordinates.

``` bash

module load bedops 

# Retrieve gene coordinates for B73 NAM5
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3

# Convert gff3 to bed
gff2bed < Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3 > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.bed

# Get only genes
awk '$8=="gene"' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.bed > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed

# Recover locations using the bed file of B73 NAM5
grep -w -f MPG_55_genes_Zeng_2024.txt Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed > MPGs_Zeng_2024.full.bed

# Keep only first 5 columns
cut -f1-5 MPGs_Zeng_2024.full.bed > MPGs_Zeng_2024_5col.bed
# 55 recovered
```

Zeng used a list of core genes as comparison in their figure 5. This
list of core gene is from Hufford et al 2021 (10.1126/science.abg5289).
I couldn’t find their ID though.

## GO annotation

``` r
# Check if MPGs are in the lot (should not be)
MPGs <- read.table("data/MPG_55_genes_Zeng_2024.txt")

list_ego_results <- ego_analysis(unique(MPGs$V1))

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)
```

    $ego_BP
    [1] 16

    $ego_CC
    [1] 2

    $ego_MF
    [1] 7

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="BP") %>%
  head(16) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("BP GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

![](images/BP_GO_55_MPGs.png)

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="CC") %>%
  head(2) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("CC GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

![](images/CC_GO_55_MPGs.png)

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="MF") %>%
  head(7) %>%
  mutate(Description = fct_reorder(Description, FoldEnrich)) %>%
  ggplot(aes(x=FoldEnrich, y=Description, color=-log10(qvalue))) +
  geom_point(aes(size = Count))  + xlab("Fold enrichment") + 
  ylab("GO term") + 
  ggtitle("MF GO enrichment") +
  theme_bw() +
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) +
  theme(plot.title = element_text(hjust = 0.5)) +
  scale_size_area(max_size = 10) +
  scale_color_viridis()
```

![](images/MF_GO_55_MPGs.png)

## DNA methylation at MPGs

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files

source activate cgmaptools

# Keep chr,start,end,strand from the bed file
cut -f1,2,3,6 MPGs_Zeng_2024.bed > MPGs_Zeng_2024.simple.bed

# Split up and down in 6 regions of 500 bp (3kb downstream and upstream)
# and the genes in 30 pieces
cgmaptools bed2fragreg -i MPGs_Zeng_2024.simple.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o MPGs_Zeng_2024.frag.3kb.bed

frag_file="MPGs_Zeng_2024.frag.3kb.bed"
out_folder="MPGs_Zeng_2024"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd CGmap_files

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="MPGs_Zeng_2024"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

## Test for differential methylation at MPGs

### Import cgmaptools files

Import mfg files in R

``` r
SC_rep1_mCG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep1.CG.mfg", header = T, row.names = 1)
SC_rep1_mCHG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep1.CHG.mfg", header = T, row.names = 1)
SC_rep1_mCHH <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep1.CHH.mfg", header = T, row.names = 1)

SC_rep1 <- list(mCG=SC_rep1_mCG, mCHG=SC_rep1_mCHG, mCHH=SC_rep1_mCHH)

SC_rep2_mCG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep2.CG.mfg", header = T, row.names = 1)
SC_rep2_mCHG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep2.CHG.mfg", header = T, row.names = 1)
SC_rep2_mCHH <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep2.CHH.mfg", header = T, row.names = 1)

SC_rep2 <- list(mCG=SC_rep2_mCG, mCHG=SC_rep2_mCHG, mCHH=SC_rep2_mCHH)

SC_rep3_mCG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep3.CG.mfg", header = T, row.names = 1)
SC_rep3_mCHG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep3.CHG.mfg", header = T, row.names = 1)
SC_rep3_mCHH <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/SC_rep3.CHH.mfg", header = T, row.names = 1)

SC_rep3 <- list(mCG=SC_rep3_mCG, mCHG=SC_rep3_mCHG, mCHH=SC_rep3_mCHH)

pollen_rep1_mCG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep1.CG.mfg", header = T, row.names = 1)
pollen_rep1_mCHG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep1.CHG.mfg", header = T, row.names = 1)
pollen_rep1_mCHH <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep1.CHH.mfg", header = T, row.names = 1)

pollen_rep1 <- list(mCG=pollen_rep1_mCG, mCHG=pollen_rep1_mCHG, mCHH=pollen_rep1_mCHH)

pollen_rep2_mCG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep2.CG.mfg", header = T, row.names = 1)
pollen_rep2_mCHG <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep2.CHG.mfg", header = T, row.names = 1)
pollen_rep2_mCHH <- read.table("data/cgmaptools_data/MPGs_Zeng_2024/pollen_rep2.CHH.mfg", header = T, row.names = 1)

pollen_rep2 <- list(mCG=pollen_rep2_mCG, mCHG=pollen_rep2_mCHG, mCHH=pollen_rep2_mCHH)

list_methylation_SC_pollen <- list(SC_rep1=SC_rep1, SC_rep2=SC_rep2, SC_rep3=SC_rep3, pollen_rep1=pollen_rep1, pollen_rep2=pollen_rep2)
```

### Methylation difference 500 bp usptream TSS

Consider the three SC and two pollen replicates and make a GLM with a
quasibinomial family type. Use the 500 bp upstream bin R6 to extract
data from the mfg files (cgmaptools mfg) used to generate the DNA
methylation plots

#### mCG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCG["total_sum_mC","U6"])))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCG["total_sum_NO","U6"])))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)    
    (Intercept)  0.62126    0.04126  15.058 0.000636 ***
    conditionSC  0.42123    0.05591   7.534 0.004848 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 0.4988573)

        Null deviance: 29.7742  on 4  degrees of freedom
    Residual deviance:  1.4969  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCHG["total_sum_mC","U6"])))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCHG["total_sum_NO","U6"])))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)  
    (Intercept)  0.29554    0.08844   3.342   0.0443 *
    conditionSC  0.19159    0.11670   1.642   0.1992  
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 2.060716)

        Null deviance: 11.744  on 4  degrees of freedom
    Residual deviance:  6.194  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHH

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCHH["total_sum_mC","U6"])))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) x$mCHH["total_sum_NO","U6"])))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")

model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)    
    (Intercept) -2.99396    0.09209 -32.511  6.4e-05 ***
    conditionSC  0.68918    0.11331   6.082  0.00892 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 2.989052)

        Null deviance: 125.6468  on 4  degrees of freedom
    Residual deviance:   8.8914  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

### Methylation difference at gene body

#### mCG

We need to sum the 30 bins (R1-R30)

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)    
    (Intercept)  1.68373    0.05812  28.971 9.03e-05 ***
    conditionSC  0.60547    0.07842   7.721  0.00452 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 4.623867)

        Null deviance: 284.51  on 4  degrees of freedom
    Residual deviance:  13.90  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCHG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCHG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)    
    (Intercept)  1.00020    0.04227   23.66 0.000165 ***
    conditionSC  0.63462    0.05661   11.21 0.001522 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 3.822742)

        Null deviance: 486.695  on 4  degrees of freedom
    Residual deviance:  11.468  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

#### mCHH

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCHH["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC_pollen, function(x) sum(x$mCHH["total_sum_NO",7:36]))))),
  condition  = factor(c("SC","SC","SC",
                        "pollen","pollen"))
)


plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                Estimate Std. Error t value Pr(>|t|)    
    (Intercept) -2.82277    0.07850 -35.957 4.73e-05 ***
    conditionSC  0.38933    0.09338   4.169   0.0251 *  
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 16.33886)

        Null deviance: 345.183  on 4  degrees of freedom
    Residual deviance:  48.371  on 3  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

## Map all sRNAs on MPGs

Use another approach, by mapping sRNAs directly to the 56 genes

``` bash

module load gcc bedtools2 bowtie

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_PC_genes/MPG_analysis/

# Extract fasta from the 56 PMGs
bedtools getfasta -fi /user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa -bed MPGs_Zeng_2024.bed > MPGs_Zeng_2024.fa

seqkit stats MPGs_Zeng_2024.fa
file               format  type  num_seqs  sum_len  min_len  avg_len  max_len
MPGs_Zeng_2024.fa  FASTA   DNA         55  233,284      225  4,241.5  112,415

bowtie-build -f MPGs_Zeng_2024.fa MPGs_Zeng_2024

bowtie -S -l 37 -n 0 -x MPGs_Zeng_2024 --threads 8 -f ../../all_sRNAs_18_37nt.fa | \
  samtools sort | samtools view -F 4 -b -o all_sRNAs_18_37nt_MPGs.bam -

# reads processed: 4116474
# reads with at least one alignment: 55518 (1.35%)
# reads that failed to align: 4060956 (98.65%)

samtools view -b all_sRNAs_18_37nt_MPGs.bam | samtools bam2fq | \
seqkit fq2fa - -o all_sRNAs_18_37nt_MPGs.fa
```

55,518 sRNAs map MPGs.

## Sequence diversity sRNAs mapping MPGs

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_MPGs <- fasta_to_df("data/annotated_sRNAs/all_sRNAs_18_37nt_MPGs.fa")

df_RPM_long_MPGs <- df_RPM_long %>% filter(sequence %in% df_MPGs$sequence)

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_MPGs_clean <- df_RPM_long_MPGs %>% filter(!sequence %in% list_rRF_tRF_sequences)

saveRDS(df_RPM_long_MPGs_clean, "data/df_RPM_long_MPGs.Rds")

list_MPG_sRNAs <- df_RPM_long_MPGs %>% pull(sequence) %>% unique() %>% as.character()

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_MPGs <- lapply(list_unique_sRNAs, function(x) x[x %in% list_MPG_sRNAs])

# Total sRNAs
length(unique(unlist(list_unique_sRNAs_MPGs)))
# 53722

# Number per sample
lapply(list_unique_sRNAs_MPGs, length)
```

    $F5
    [1] 17794

    $F6
    [1] 11756

    $F7
    [1] 11410

    $F8
    [1] 8781

    $F9
    [1] 4485

    $SC
    [1] 7660

    $pollen
    [1] 18948

``` r
df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

df_RPM_long_sum <- df_RPM_long_MPGs %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>% 
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping at MPGs") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_mapping_MPGs.png)

Clear enrichment for 24-nt sRNAs in F5.

``` r
df_RPM_long_sum %>% filter(size=="24") %>%
  ggplot(aes(x = tissue, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
   scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of 24-nt sRNAs mapping at MPGs") +
  ylab("Number of sequences") +
  xlab("") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_24nt_mapping_MPGs.png)

How many unique 24-nt sRNAs mapping MPGs across samples:

``` r
list_24nt <- df_RPM_long_MPGs %>% filter(size=="24") %>% pull(sequence) %>% unique() %>% as.character()
```

8607 unique 24-nt sequences.

## RPM sRNAs mapping MPGs

``` r
df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

long_df_rpm_size <- df_RPM_long_MPGs %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")


ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("Abundance of sRNAs mapping at MPGs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_MPGs.png)

``` r
col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_mean %>%  filter(size=="24") %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Abundance of 24-nt sRNAs mapping at MPGs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_MPGs_24nt.png)

### Plots without pollen

``` r
col <- c("#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_mean %>% filter(tissue!="pollen") %>% 
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("MPGs sRNAs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_MPGs_wo_pollen.png)

``` r
col <- c("#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_mean %>% filter(tissue!="pollen") %>% filter(size=="24") %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("MPGs sRNAs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_MPGs_wo_pollen_24nt.png) \#.

## Metagene expression profile

Methods for plotting methylation described in [Zeng et al
2024](https://www.nature.com/articles/s41467-024-52620-y#Sec16):

> Metagene methylation profiles were produced using the CGmapTools MFG
> tool v1.271. Methylation values for whole genes and promoters
> (upstream 600-bp) were obtained with the CGmapTools MTR tool. Genes or
> promoters lacking at least 30 informative CGs were removed from the
> analysis. Since the number of informative cytosines varied depending
> on the source methylome data, each of the five tissues retained
> different numbers of genes and promoters.

See more method in [Gent et al
2022](https://academic.oup.com/plcell/article/34/10/3685/6625667?guestAccessKey=#374769956).

CGmaptools publication: [Guo et al
2018](https://doi.org/10.1093/bioinformatics/btx595) CGmaptools Manual:
<https://cgmaptools.github.io/quick-start/>

List of core genes (W22):
<https://github.com/dawelab/MethylatedPollenGenes/blob/main/Data/Zm-W22-REFERENCE-NRGENE-2.0_Zm00004b.1_Core_pollen.gff3>
from [Hufford et al 2021](10.1126/science.abg5289).

Download list

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/zeng_2024

# AGPv4 name system
wget https://raw.githubusercontent.com/dawelab/MethylatedPollenGenes/refs/heads/main/Data/Zm-W22-REFERENCE-NRGENE-2.0_Zm00004b.1_Core_pollen.gff3

cut -f3 Zm-W22-REFERENCE-NRGENE-2.0_Zm00004b.1_Core_pollen.gff3 | grep "gene" | wc -l
759

# NAM5 name system
wget https://raw.githubusercontent.com/dawelab/MethylatedPollenGenes/refs/heads/main/Data/df_RedefineEpailele.csv

sed 's/,/\t/g' df_RedefineEpailele.csv > df_RedefineEpailele.tsv

cut -f12 df_RedefineEpailele.tsv | sort | uniq -c
  28291 Core Gene
   7704 Dispensable Gene
   2626 Near-Core Gene
    415 Private Gene
      1 class
```

Steps:

- (if starting with bismark output) Convert bismark coverage2cytosine
  output file into a cgmap file with `cgmaptools convert bismark2cgmap`
- Calculate DNA methylation level at defined regions using
  `cgmaptools mtr`
- Extract DNA methylation from defined features (e.g. genes) with
  `cgmaptools mfg`
- Draw a plot of the methylation profiles across features with
  `cgmaptools fragreg`

### Metagene plots

Combine samples on the same plot (check
<https://cgmaptools.github.io/cgmaptools_documentation/graphics.html#fragreg>)

### plot_mfg.sh

``` bash

#!/usr/bin/env bash

# Name region
frag_file=$1

# Load R
module load r

for i in CG CHG CHH; do
  # Replace sense_ave_mC by sample name
  head -1 $(\ls -1 $i.*.$frag_file.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
  for F in ${i}.*.$frag_file.mfg; do
     # Replace "Region_ID" by "Sample" in the header
     sample=$(echo "$F" | cut -d. -f2)
     grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
  done >> $i.$frag_file.xls
  
  # Generate PDF
  cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
done
```

### Retrieve CGmap files

``` bash

find /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/ -name "*.CGmap.gz" -exec cp {} CGmap_files/ \;

# cgmaptools mfg takes only unzipped files as input
gunzip *gz

# Rename SRR22950188.CGmap and SRR22950189.CGmap
mv SRR22950187.CGmap leaf_W22_rep1.CGmap
mv SRR22950188.CGmap leaf_W22_rep2.CGmap
mv SRR22950189.CGmap leaf_B73.CGmap
```

### Methylation plots at the 55 MPGs

``` bash
source activate cgmaptools

frag_file="MPGs_Zeng_2024.frag.3kb.bed"
out_folder="MPGs_Zeng_2024"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd CGmap_files

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="MPGs_Zeng_2024"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Methylation plots for all PC-genes

``` bash

source activate cgmaptools

# Get B73 NAM5 gene annotation
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3

# Convert gff3 to bed
module load bedops
gff2bed < Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3 > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.bed

# Keep only gene entries
awk '$8=="gene"' Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.bed > Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed

# Keep only 4 columns
cut -f1,2,3,6 Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed > genes.bed

# Split up and down in 6 regions of 500 bp
cgmaptools bed2fragreg -i genes.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o genes.3kb.frag

source activate cgmaptools

frag_file="genes.3kb.frag"
out_folder="all_genes"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd all_genes

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="all_genes"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Methylation plots for all TEs

``` bash

# Get TE coordinated
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.TE.gff3.gz

cd ~/genomes/B73_NAM5/TE_NAM5_annotations

module load bedops

gff2bed < Zm-B73-REFERENCE-NAM-5.0.TE.gff3 > TE_NAM5.sorted.bed

# Get rid off non TEs
cat not_TE.txt
Cent/CentC
knob/knob180
rDNA/spacer
subtelomere/4-12-1
knob/TR-1
repeat_region

grep -v -f not_TE.txt TE_NAM5.sorted.bed > TE_NAM5.sorted.cleaned.bed

wc -l TE_NAM5.sorted.cleaned.bed
1222243 TE_NAM5.sorted.cleaned.bed

source activate cgmaptools

cut -f1,2,3,6 TE_NAM5.sorted.cleaned.bed > TEs.bed

wc -l TEs.bed
1222243 TEs.bed

cgmaptools bed2fragreg -i TEs.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o TEs.3kb.frag

frag_file="TEs.3kb.frag"
out_folder="all_TEs"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd all_TEs

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="all_TEs"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

### Methylation plots for TEs mapped by F5 24-nt sRNAs

2026-07-01. Discussion to restrict DNA meth profile to TEs mapped by F5
sRNAs

``` r
df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")

df_RPM_long_TEs_F5 <- df_RPM_long_TEs %>% filter(tissue=="F5" & size=="24" & RPM>0) %>% droplevels()

# 42953 sRNAs
F5_24nt <- unique(df_RPM_long_TEs_F5$sequence)

# Export as fasta
make_fasta(vector_sequence = as.vector(F5_24nt), path_output = "data/F5_24nt_TEs.fa")
```

Create a bowtie index for all TEs

``` bash

cd /user/zicola/u14929/genomes/B73_NAM5/TE_NAM5_annotations

mkdir TE_bowtie_all

wc -l TE_NAM5.sorted.cleaned.bed
1222243 TE_NAM5.sorted.cleaned.bed

# Check if ID are unique
cut -f10 TE_NAM5.sorted.cleaned.bed | cut -d";" -f1 | sort | uniq | wc -l
1222243

cut -f10 TE_NAM5.sorted.cleaned.bed | cut -d";" -f1 | cut -d"=" -f2 > id_TEs.txt

cut -f1-3 TE_NAM5.sorted.cleaned.bed > coordinates.txt

paste coordinates.txt id_TEs.txt > TE_NAM5.sorted.cleaned.id.bed

# Retrieve fasta sequences. Use only name of TE
bedtools getfasta -nameOnly -bed TE_NAM5.sorted.cleaned.id.bed -fi ../Zm-B73-REFERENCE-NAM-5.0.fa >  TE_NAM5.sorted.cleaned.id.fa

seqkit stats TE_NAM5.sorted.cleaned.id.fa
file                          format  type   num_seqs        sum_len  min_len  avg_len  max_len
TE_NAM5.sorted.cleaned.id.fa  FASTA   DNA   1,222,243  1,381,939,190       50  1,130.7   36,189


# Create a table with TE informations
cut -f10 TE_NAM5.sorted.cleaned.bed | cut -d";" -f2 | cut -d"=" -f2 > name_TEs.txt
cut -f10 TE_NAM5.sorted.cleaned.bed | cut -d";" -f3 | cut -d"=" -f2 > classification_TEs.txt
cut -f8 TE_NAM5.sorted.cleaned.bed > name2_TEs.txt

paste id_TEs.txt name_TEs.txt name2_TEs.txt classification_TEs.txt > summary_TEs.txt
# Add header
sed -i '1 i\ID\tname\tname2\tclassification' summary_TEs.txt

# Include coordinates
paste coordinates.txt id_TEs.txt name_TEs.txt name2_TEs.txt classification_TEs.txt > summary_TEs_with_coordinates.txt
# Add header
sed -i '1 i\chr\tstart\tend\tID\tname\tname2\tclassification' summary_TEs_with_coordinates.txt

# Make bowtie index
srun -p scc-cpu --time=01:00:00 bowtie-build -f TE_NAM5.sorted.cleaned.id.fa TE_NAM5_sorted_cleaned


cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs

dos2unix F5_24nt_TEs.fa

index="/user/zicola/u14929/genomes/B73_NAM5/TE_NAM5_annotations/TE_NAM5_sorted_cleaned"

srun -p scc-cpu --time=01:00:00 bowtie -S -l 37 -n 0 -x $index --threads 8 -f F5_24nt_TEs.fa | \
  samtools sort | samtools view -F 4 -b -o F5_24nt_TEs.bam -

# reads processed: 42953
# reads with at least one alignment: 42583 (99.14%)
# reads that failed to align: 370 (0.86%)

samtools view F5_24nt_TEs.bam | cut -f3 | sort | uniq > F5_24nt_TEs.TE_ID

wc -l F5_24nt_TEs.TE_ID
34375 F5_24nt_TEs.TE_ID
```

1,222,243 unique TEs and 34375 are mapped by F5 24-nt sRNAs.

Out of 42,953 24-nt F5 sRNAs, 42,583 map to TEs (99%).

About 2x more Gypsy than copia LTRs.

``` r
summary_TEs <- read.delim("data/summary_TEs.txt")

table(summary_TEs$classification)
```

Retrieve coordinates of the 34375 TEs

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs

bed_TE="/user/zicola/u14929/genomes/B73_NAM5/TE_NAM5_annotations/TE_NAM5.sorted.cleaned.bed"

TE_list="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs/F5_24nt_TEs.TE_ID"


grep -w -f $TE_list $bed_TE > TE_NAM5.sorted.cleaned.F5_mapped.bed

# Keep only chr start end strand
cut -f1,2,3,6 TE_NAM5.sorted.cleaned.F5_mapped.bed > TE_NAM5.sorted.cleaned.F5_mapped.CGmap.bed


# Now generate meth plot
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/F5_TEs

cp /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs/TE_NAM5.sorted.cleaned.F5_mapped.CGmap.bed .

source activate cgmaptools

cgmaptools bed2fragreg -i TE_NAM5.sorted.cleaned.F5_mapped.CGmap.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o TEs_F5.3kb.frag

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files

frag_file="F5_TEs/TEs_F5.3kb.frag"
out_folder="F5_TEs"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd F5_TEs

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="F5_TEs"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

#### Types of TE mapped

Check what types of TEs are the 34,375

``` r
summary_TEs <- read.delim("data/summary_TEs_with_coordinates.txt")

TE_F5 <- read.delim("data/F5_24nt_TEs.TE_ID", header=F)

summary_TEs_F5 <- summary_TEs %>% filter(ID %in% TE_F5$V1)

table(summary_TEs_F5$classification) %>% kable()
```

DNA/DTA 451 DNA/DTC 3190 DNA/DTH 305 DNA/DTM 899 DNA/DTT 33 DNA/Helitron
461 LINE/L1 161 LINE/RTE 45 LINE/unknown 29 LTR/Copia 11070 LTR/CRM 302
LTR/Gypsy 16265 LTR/unknown 607 MITE/DTA 201 MITE/DTC 18 MITE/DTH 213
MITE/DTM 55 MITE/DTT 70

#### Map F5-mapped TEs

``` r
require(GenomicRanges)
require(valr)

# Turn df in gr
#anno_file_1 <- summary_TEs %>% filter(chr=="chr1") %>% filter(classification == "LINE/RTE") %>% select(name,chr, start, end)

anno_file_1 <- summary_TEs_F5 %>% filter(classification == "LTR/Copia") %>% select(name,chr, start, end)

gr <- GRanges(anno_file_1$chr,IRanges(start=anno_file_1$start, end=anno_file_1$end, names=anno_file_1$name))

# Define the sequence lengths for your genome
# (e.g., 50Mb for chr1 and 30Mb for chr2)
# seqlengths <- c(chr1 = 308452471)

seqlengths <- c(chr1 = 308452471, chr2 = 243675191, chr3 = 238017767, chr4 = 250330460, chr5 = 226353449, chr6 = 181357234, chr7 = 185808916, chr8 = 185808916, chr9 = 163004744, chr10 = 152435371)

# Create tiles of equal length
bins <- tileGenome(seqlengths, tilewidth = 10000, cut.last.tile.in.chrom = TRUE)

# Count the number of original ranges overlapping each bin
bin_counts <- countOverlaps(bins, gr)

df_bins <- gr_to_bed(bins)
df_bins$score <- bin_counts
df_bins2 <- df_bins[,c(1,2,3,5)]

anno_file_1 <- df_bins2 %>% mutate(name=rep("flop",dim(df_bins)[1]), .before=chrom) %>% filter(score!=0)

#chr1 <-  chromoMap_file %>% filter(chr=="chr1")

chromoMap(list(chromoMap_file),list(anno_file_1),
          data_based_color_map = T,
          data_type = "numeric",
          plots = "bar",
          heat_map = F)
```

### Methylation plots for TEs unmapped by F5 24-nt sRNAs

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files

mkdir TE_not_mapped_F5_24nt && cd $_

bed_TE="/user/zicola/u14929/genomes/B73_NAM5/TE_NAM5_annotations/TE_NAM5.sorted.cleaned.bed"

TE_list="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs/F5_24nt_TEs.TE_ID"

grep -v -w -f $TE_list $bed_TE > TE_NAM5.sorted.cleaned.F5_unmapped.bed

wc -l TE_NAM5.sorted.cleaned.F5_unmapped.bed
1187868 TE_NAM5.sorted.cleaned.F5_unmapped.bed


# Keep only chr start end strand
cut -f1,2,3,6 TE_NAM5.sorted.cleaned.F5_unmapped.bed > TE_NAM5.sorted.cleaned.F5_unmapped.CGmap.bed


source activate cgmaptools

cgmaptools bed2fragreg -i TE_NAM5.sorted.cleaned.F5_unmapped.CGmap.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o TEs_unmapped_F5.3kb.frag


frag_file="TE_not_mapped_F5_24nt/TEs_unmapped_F5.3kb.frag"
out_folder="TE_not_mapped_F5_24nt"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd TE_not_mapped_F5_24nt

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="TEs_unmapped_F5_24nt"

# Load R
module load r

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

## Compare methylation at TEs mapped by F5 24nt vs TEs not mapped

### Import cgmaptools files

Import mfg files in R

``` r
SC_rep1_mCG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep1.CG.mfg", header = T, row.names = 1)
SC_rep1_mCHG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep1.CHG.mfg", header = T, row.names = 1)
SC_rep1_mCHH <- read.table("data/metaplots/F5_24nt_TEs/SC_rep1.CHH.mfg", header = T, row.names = 1)

SC_rep1 <- list(mCG=SC_rep1_mCG, mCHG=SC_rep1_mCHG, mCHH=SC_rep1_mCHH)

SC_rep2_mCG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep2.CG.mfg", header = T, row.names = 1)
SC_rep2_mCHG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep2.CHG.mfg", header = T, row.names = 1)
SC_rep2_mCHH <- read.table("data/metaplots/F5_24nt_TEs/SC_rep2.CHH.mfg", header = T, row.names = 1)

SC_rep2 <- list(mCG=SC_rep2_mCG, mCHG=SC_rep2_mCHG, mCHH=SC_rep2_mCHH)

SC_rep3_mCG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep3.CG.mfg", header = T, row.names = 1)
SC_rep3_mCHG <- read.table("data/metaplots/F5_24nt_TEs/SC_rep3.CHG.mfg", header = T, row.names = 1)
SC_rep3_mCHH <- read.table("data/metaplots/F5_24nt_TEs/SC_rep3.CHH.mfg", header = T, row.names = 1)

SC_rep3 <- list(mCG=SC_rep3_mCG, mCHG=SC_rep3_mCHG, mCHH=SC_rep3_mCHH)

list_methylation_SC_TE_mapped <- list(SC_rep1_mapped=SC_rep1, SC_rep2_mapped=SC_rep2, SC_rep3_mapped=SC_rep3)

SC_rep1_mCG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep1.CG.mfg", header = T, row.names = 1)
SC_rep1_mCHG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep1.CHG.mfg", header = T, row.names = 1)
SC_rep1_mCHH <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep1.CHH.mfg", header = T, row.names = 1)

SC_rep1 <- list(mCG=SC_rep1_mCG, mCHG=SC_rep1_mCHG, mCHH=SC_rep1_mCHH)

SC_rep2_mCG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep2.CG.mfg", header = T, row.names = 1)
SC_rep2_mCHG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep2.CHG.mfg", header = T, row.names = 1)
SC_rep2_mCHH <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep2.CHH.mfg", header = T, row.names = 1)

SC_rep2 <- list(mCG=SC_rep2_mCG, mCHG=SC_rep2_mCHG, mCHH=SC_rep2_mCHH)

SC_rep3_mCG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep3.CG.mfg", header = T, row.names = 1)
SC_rep3_mCHG <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep3.CHG.mfg", header = T, row.names = 1)
SC_rep3_mCHH <- read.table("data/metaplots/TEs_unmapped_F5_24nt/SC_rep3.CHH.mfg", header = T, row.names = 1)

SC_rep3 <- list(mCG=SC_rep3_mCG, mCHG=SC_rep3_mCHG, mCHH=SC_rep3_mCHH)

list_methylation_SC_TE_unmapped <- list(SC_rep1_unmapped=SC_rep1, SC_rep2_unmapped=SC_rep2, SC_rep3_unmapped=SC_rep3)

list_methylation_SC <- c(list_methylation_SC_TE_mapped, list_methylation_SC_TE_unmapped)
```

### mCG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_mapped","SC_mapped","SC_mapped",
                        "SC_unmapped","SC_unmapped","SC_unmapped"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                         Estimate Std. Error t value Pr(>|t|)    
    (Intercept)           2.96163    0.01282  230.93 2.11e-09 ***
    conditionSC_unmapped -0.25477    0.01345  -18.95 4.57e-05 ***
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 96.7236)

        Null deviance: 37351.08  on 5  degrees of freedom
    Residual deviance:   387.75  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

### mCHG

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHG["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHG["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_mapped","SC_mapped","SC_mapped",
                        "SC_unmapped","SC_unmapped","SC_unmapped"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                         Estimate Std. Error t value Pr(>|t|)    
    (Intercept)           2.08293    0.01352  154.04 1.07e-08 ***
    conditionSC_unmapped -0.23809    0.01419  -16.78 7.39e-05 ***
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 200.6139)

        Null deviance: 60206.06  on 5  degrees of freedom
    Residual deviance:   801.51  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

### mCHH

``` r
df <- data.frame(
  methylated = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHH["total_sum_mC",7:36]))))),
  total      = as.vector(unlist((lapply(list_methylation_SC, function(x) sum(x$mCHH["total_sum_NO",7:36]))))),
  condition  = factor(c("SC_mapped","SC_mapped","SC_mapped",
                        "SC_unmapped","SC_unmapped","SC_unmapped"))
)

plot(df$methylated/df$total*100~df$condition, ylab = "% methylation", xlab="Category",
     main="DNA methylation levels")


model <- glm(
  cbind(methylated, total - methylated) ~ condition,
  family = quasibinomial,
  data = df
)

summary(model)
```

    Call:
    glm(formula = cbind(methylated, total - methylated) ~ condition, 
        family = quasibinomial, data = df)

    Coefficients:
                         Estimate Std. Error t value Pr(>|t|)    
    (Intercept)          -2.14732    0.05780 -37.153 3.13e-06 ***
    conditionSC_unmapped -0.08017    0.06123  -1.309    0.261    
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 14164.99)

        Null deviance: 80201  on 5  degrees of freedom
    Residual deviance: 56320  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

1.  

# Analysis 24-PHAS loci

24-nt phasiRNAs are known to be produced in maize reproductive tissues
and seem to target DNA methylation. Let’s identify potential 24-nt
phasiRNA loci (24-PHAS loci) in our data.

### Get chr1-chr10 from B73 AGPv2

Zhai et al 2015 provide PHAS loci coordinates based on B73 AGPv2. We
need to convert them to B73 NAM5 assembly (used in our manuscript).

- Get B73 AGPv2 genome assembly on USCS
  (<https://www.ncbi.nlm.nih.gov/nuccore>). Download the 10 fasta files
  of each chromosomes.
- Retrieve the PHAS coordinates from supplementary table of Zhai et al
  2015
- Retrieve fasta sequences from each PHAS from AGPv2 B73
- Map these sequences on B73 NAM5
- Use B73 NAM5 loci to map our sRNAs
- Use the B73 NAM5 coordinates to generate methylation plots

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/B73_v2

grep ">" B73_AGPv2.fasta
>GK000033.2 TPA: Zea mays chromosome 3
>GK000031.2 TPA: Zea mays chromosome 1
>GK000032.2 TPA: Zea mays chromosome 2
>CM000780.2 Zea mays chromosome 4
>CM000781.2 Zea mays chromosome 5
>CM000782.2 Zea mays chromosome 6
>CM000784.2 Zea mays chromosome 8
>CM000785.2 Zea mays chromosome 9
>CM000786.2 Zea mays chromosome 10
>GK000034.2 TPA: Zea mays chromosome 7

# Rename chromosome to match NAM5 system (chrX)
sed -E 's/^>(GK|CM)[0-9.]+ Zea mays chromosome ([0-9]+)/>chr\2/' B73_AGPv2.fasta > B73_AGPv2.renamed.fasta
sed -i -E 's/^>(GK|CM)[0-9.]+ TPA: Zea mays chromosome ([0-9]+)/>chr\2/' B73_AGPv2.renamed.fasta

grep ">" B73_AGPv2.renamed.fasta
>chr3
>chr1
>chr2
>chr4
>chr5
>chr6
>chr8
>chr9
>chr10
>chr7

# Index fasta file
module load gcc samtools
samtools faidx B73_AGPv2.renamed.fasta
```

### Map 24-PHAS loci on B73 NAM5

Get coordinates of the 24-PHAS loci from supp table 2 of the paper Zhai
et al 2015
<https://www.pnas.org/doi/suppl/10.1073/pnas.1418918112#supplementary-materials>

Download the Excel file pnas.1418918112.sd02.xlsx and paste the
coordinates on a text file (PHAS24.bed)

176 24-PHAS loci based on B73 AGPv2 coordinates. I need to map the
sequences on B73 NAM5 to update coordinates.

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi24_Zhai_2015

# Add fasta header > before each chromosome
sed -i 's/>/chr/g' PHAS24.bed

# Get fasta sequences for these loci
bedtools getfasta -fi B73_AGPv2.renamed.fasta -bed PHAS24.bed -fo PHAS24.fa

# Map sequences
bowtie -x ~/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5 -f PHAS24.fa -S > PHAS24.sam
# reads processed: 176
# reads with at least one alignment: 158 (89.77%)
# reads that failed to align: 18 (10.23%)
# Reported 158 alignments

cut -f1 PHAS24.sam | wc -l
158

# I recovered 158/176 loci

# Convert sam to bed
module load bedops/2.4.41 bedtools2/2.31.1
sam2bed < PHAS24.sam > PHAS24.NAM5.bed

# Keep only first 3 columns
cut -f1-3 PHAS24.NAM5.bed > PHAS24.NAM5.col1_3.bed

# Get statistics on the bed files
# scripts/bed_length_stats.sh

# Original 24-nt PHASI loci
bash ~/SCRIPTS/diverse/bed_length_stats.sh PHAS24.bed
Count   176
Min     400
Max     2059
Average 898.13

# 24-nt PHASI loci transposed to NAM5
bash ~/SCRIPTS/diverse/bed_length_stats.sh PHAS24.NAM5.col1_3.bed
Count   158
Min     400
Max     2059
Average 885.05
```

The loci are on average 900 nt long, with the smallest at 400 and the
biggest at 2 kb.

## Methylation at 24-PHAS loci

``` bash

source activate cgmaptools

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/summary_CGmap_files

wc -l /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi24_Zhai_2015/PHAS24.NAM5.col1_3.bed
158 

cp /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi24_Zhai_2015/PHAS24.NAM5.col1_3.bed .

# Add a . as fourth column to avoid bug from bed2fragreg
awk '{print $0 "\t."}' PHAS24.NAM5.col1_3.bed > PHAS24.NAM5.col1_3.fixed.bed

cgmaptools bed2fragreg -i PHAS24.NAM5.col1_3.fixed.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PHAS24.NAM5.col1_3.frag.3kb.bed

frag_file="PHAS24.NAM5.col1_3.frag.3kb.bed"
out_folder="PHAS24"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd PHAS24

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PHAS24"

# Load R
module load r

# Create the summary file to generate the PDF

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

Check difference

``` r
prop.test(x = c(455, 408), n = c(618, 644))
```

``` r
prop.test(x = c(1344, 838), n = c(1818, 1289))
```

## Mapping sRNAs at 24-PHAS loci

``` bash

module load gcc bedtools2 bowtie

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi24_Zhai_2015

# Merge overlapping 24-PHAS loci
bedtools merge -i PHAS24.NAM5.col1_3.bed > PHAS24.NAM5.col1_3.merged.bed

# Extract fasta from the 56 PMGs from B73 NAM5
bedtools getfasta -fi /user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa -bed PHAS24.NAM5.col1_3.merged.bed > PHAS24.NAM5.fa

seqkit stats PHAS24.NAM5.fa
file            format  type  num_seqs  sum_len  min_len  avg_len  max_len
PHAS24.NAM5.fa  FASTA   DNA        149  136,606      400    916.8    2,082

bowtie-build -f PHAS24.NAM5.fa PHAS24_NAM5

bowtie -S -l 37 -n 0 -x PHAS24_NAM5 --threads 8 -f ../../all_sRNAs_18_37nt.fa | \
  samtools sort | samtools view -F 4 -b -o all_sRNAs_18_37nt_PHAS24_NAM5.bam -

# reads processed: 4116474
# reads with at least one alignment: 28426 (0.69%)
# reads that failed to align: 4088048 (99.31%)

samtools view -b all_sRNAs_18_37nt_PHAS24_NAM5.bam | samtools bam2fq | \
seqkit fq2fa - -o all_sRNAs_18_37nt_PHAS24_NAM5.fa
```

### Sequence diversity sRNAs mapping 24-PHAS loci

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_PHAS <- fasta_to_df("data/annotated_sRNAs/all_sRNAs_18_37nt_PHAS24_NAM5.fa")

df_RPM_long_PHAS <- df_RPM_long %>% filter(sequence %in% df_PHAS$sequence)

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_PHAS_clean <- df_RPM_long_PHAS %>% filter(!sequence %in% list_rRF_tRF_sequences)

saveRDS(df_RPM_long_PHAS_clean, "data/df_RPM_long_24_PHAS.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

# Check number of unique 24-nt sRNAs
sRNA_24nt_PHAS <- df_RPM_long_PHAS %>% filter(size=="24") %>% dplyr::select(sequence) %>% unique()
# 7224 (7166 when tRFs and rRFs removed)

# List sequences across samples
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_24nt_PHAS$sequence])

lapply(list_unique_sRNAs_24nt, length)
```

Number of unique 24-nt sRNAs mapping at 24-PHAS loci:

    $F5
    [1] 3208

    $F6
    [1] 1668

    $F7
    [1] 1310

    $F8
    [1] 1064

    $F9
    [1] 562

    $SC
    [1] 913

    $pollen
    [1] 5725

``` r
# Check non-overlapping sRNAs

df_RPM_long_sum <- df_RPM_long_PHAS %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>% 
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of 24-nt sRNAs mapping at 24-PHAS loci") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_mapping_24_PHAS.png)

``` r
df_RPM_long_sum %>% filter(size %in% c("18","19","20","21","22","23","24","25")) %>%
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping 24-PHAS loci") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_mapping_18_25nt_24_PHAS.png)

``` r
df_RPM_long_sum %>% filter(size=="24") %>%
  ggplot(aes(x = tissue, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of 24-nt sRNAs mapping at 24-PHAS loci") +
  ylab("Number of sequences") +
  xlab("") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sun_nb_sRNA_24nt_mapping_24_PHAS.png)

### RPM sRNAs mapping MPGs

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

long_df_rpm_size <- df_RPM_long_PHAS %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_mean %>%  filter(size=="24") %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Abundance of 24-nt sRNAs mapping at 24-PHAS loci") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_24nt_24PHAS.png)

``` r
long_df_rpm_size_mean %>% filter(size=="24") %>%
  ggplot(aes(x = tissue, y = RPM, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM - sd, ymax = RPM + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("RPM of sRNAs mapping 24-PHAS loci") +
  ylab("RPM") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

long_df_rpm_size <- df_RPM_long_PHAS %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_sum <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_sum=sum(RPM), .groups='drop')

long_df_rpm_size_sum <- reorder_samples(long_df_rpm_size_sum)


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_sum %>%  filter(size=="24") %>% 
ggplot(aes(x = tissue, y = RPM_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
   scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("Number of sRNAs mapping 24-PHAS loci") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### Proportion over all 24-nt sRNAs

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs_24nt, function(x) x %in% df_RPM_long_PHAS$sequence)






nb_PHAS <- lapply(list_unique_sRNAs_PHAS, length)

nb_total <- lapply(list_unique_sRNAs_24nt, length)

(unlist(nb_PHAS)/unlist(nb_total))*100
```

           F5        F6        F7        F8        F9        SC    pollen 
    0.8977897 1.3094780 1.6734371 2.0254707 2.4376491 2.3325924 0.7749703 

1.  

# Analysis 21-PHAS loci

## Map 21-PHAS loci on B73 NAM5

Get coordinates of the 21-PHAS loci from supp table 2 of the paper
<https://www.pnas.org/doi/suppl/10.1073/pnas.1418918112#supplementary-materials>

Download the Excel file pnas.1418918112.sd02.xlsx and paste the
coordinates on a text file (PHAS21.bed)

463 21-PHAS loci based on B73 AGPv2 coordinates. I need to map the
sequences on B73 NAM5 to update coordinates.

``` bash

module load gcc bedtools2 bowtie

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi21_Zhai_2015

# Add chr each chromosome number
sed -i 's/^/chr/g' PHAS21.bed

# Get fasta sequences for these loci (B73 AGPv2)
bedtools getfasta -fi ../B73_v2/B73_AGPv2.renamed.fasta -bed PHAS21.bed -fo PHAS21.fa

# Map sequences to B73 NAM5
bowtie -x ~/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5 -f PHAS21.fa -S > PHAS21.sam
# reads processed: 463
# reads with at least one alignment: 453 (97.84%)
# reads that failed to align: 10 (2.16%)


cut -f1 PHAS21.sam | wc -l
453

# I recovered 453/463 loci

# Convert sam to bed
module load bedops/2.4.41 samtools
sam2bed < PHAS21.sam > PHAS21.NAM5.bed

# Keep only first 3 columns
cut -f1-3 PHAS21.NAM5.bed > PHAS21.NAM5.col1_3.bed

# Get statistics on the bed files
# scripts/bed_length_stats.sh

# Original 24-nt PHASI loci
bash ~/SCRIPTS/diverse/bed_length_stats.sh PHAS21.bed
Count   463
Min     400
Max     1346
Average 666.05

# 24-nt PHASI loci transposed to NAM5
bash ~/SCRIPTS/diverse/bed_length_stats.sh PHAS21.NAM5.bed
Count   453
Min     400
Max     1346
Average 666.40
```

## Methylation at 21-PHAS loci

``` bash

source activate cgmaptools

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/summary_CGmap_files

cp /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi21_Zhai_2015/PHAS21.NAM5.col1_3.bed .

# Add a . as fourth column to avoid bug from bed2fragreg
awk '{print $0 "\t."}' PHAS21.NAM5.col1_3.bed > PHAS21.NAM5.col1_3.fixed.bed

cgmaptools bed2fragreg -i PHAS21.NAM5.col1_3.fixed.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o PHAS21.NAM5.col1_3.frag.3kb.bed

frag_file="PHAS21.NAM5.col1_3.frag.3kb.bed"
out_folder="PHAS21"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd PHAS21

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="PHAS21"

# Load R
module load r

# Create the summary file to generate the PDF

while read j; do
  for i in CG CHG CHH; do
    # Replace sense_ave_mC by sample name
    head -1 $(\ls -1 $j.$i.mfg | head -1) | gawk '{$1="Sample"; print $0;}' > $i.$frag_file.xls
    for F in *.${i}.mfg; do
       # Replace "Region_ID" by "Sample" in the header
       sample=$(echo "$F" | cut -d. -f1)
       grep "total_ave_mC" $F | sed "s/total_ave_mC/${sample}/"
    done >> $i.$frag_file.xls
    # Create the plot
    cgmaptools fragreg -i $i.$frag_file.xls -r 0.5 -o $i.$frag_file.pdf -f pdf
  done
done < list_samples.txt
```

## Mapping sRNAs at 21-PHAS loci

``` bash

module load gcc bedtools2 bowtie

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/phasiRNA_analysis/phasi21_Zhai_2015

# Merge overlapping 24-PHAS loci
bedtools merge -i PHAS21.NAM5.col1_3.bed > PHAS21.NAM5.col1_3.merged.bed

bedtools getfasta -fi /user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa -bed PHAS21.NAM5.col1_3.merged.bed > PHAS21.NAM5.fa

seqkit stats PHAS21.NAM5.fa
file            format  type  num_seqs  sum_len  min_len  avg_len  max_len
PHAS21.NAM5.fa  FASTA   DNA        446  300,448      400    673.7    1,536


bowtie-build -f PHAS21.NAM5.fa PHAS21_NAM5

bowtie -S -l 37 -n 0 -x PHAS21_NAM5 --threads 8 -f ../../all_sRNAs_18_37nt.fa | \
  samtools sort | samtools view -F 4 -b -o all_sRNAs_18_37nt_PHAS21_NAM5.bam -

# reads processed: 4116474
# reads with at least one alignment: 3757 (0.09%)
# reads that failed to align: 4112717 (99.91%)

samtools view -b all_sRNAs_18_37nt_PHAS21_NAM5.bam | samtools bam2fq | \
seqkit fq2fa - -o all_sRNAs_18_37nt_PHAS21_NAM5.fa
```

## Sequence diversity sRNAs mapping MPGs

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_PHAS <- fasta_to_df("data/annotated_sRNAs/all_sRNAs_18_37nt_PHAS21_NAM5.fa")

df_RPM_long_PHAS <- df_RPM_long %>% filter(sequence %in% df_PHAS$sequence)

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_PHAS_clean <- df_RPM_long_PHAS %>% filter(!sequence %in% list_rRF_tRF_sequences)

saveRDS(df_RPM_long_PHAS_clean, "data/df_RPM_long_21_PHAS.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

# Check number of unique 21-nt sRNAs
sRNA_21nt_PHAS <- df_RPM_long_PHAS %>% filter(size=="21") %>% dplyr::select(sequence) %>% unique()
# 1346 if rRF/tRFs remove

# List sequences across samples
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_21nt <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_21nt_PHAS$sequence])

lapply(list_unique_sRNAs_21nt, length)
```

Number of 21-nt sRNAs mapping at 21-PHAS loci:

    $F5
    [1] 253

    $F6
    [1] 120

    $F7
    [1] 98

    $F8
    [1] 89

    $F9
    [1] 22

    $SC
    [1] 59

    $pollen
    [1] 1109

``` r
# Check non-overlapping sRNAs
df_RPM_long_sum <- df_RPM_long_PHAS %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>%  
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping 21-PHAS loci") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_mapping_21_PHAS.png)

``` r
df_RPM_long_sum %>%  filter(size %in% c("18","19","20","21","22","23","24","25")) %>%
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping 21-PHAS loci") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sum_nb_sRNA_mapping_18_25nt_21_PHAS.png)

![](images/sequence_sum_nb_sRNA_mapping_18_25nt_24_PHAS.png)

``` r
df_RPM_long_sum %>% filter(size=="21") %>%
  ggplot(aes(x = tissue, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of 21-nt sRNAs mapping at 21-PHAS loci") +
  ylab("Number of sequences") +
  xlab("") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sequence_sun_nb_sRNA_21nt_mapping_21_PHAS.png)

## RPM sRNAs mapping MPGs

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

long_df_rpm_size <- df_RPM_long_PHAS %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_size_mean %>%  filter(size %in% c("18","19","20","21","22","23","24","25")) %>%
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Expression of sRNAs mapping 21-PHAS loci") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_18_25nt_21PHAS.png)

``` r
long_df_rpm_size_mean %>%  filter(size=="21") %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ylab("RPM") +
  xlab("") +
  ggtitle("Abundance of 21-nt sRNAs mapping at 21-PHAS loci") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_21nt_21PHAS.png)

## Proportion

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_21nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="21"])

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs_21nt, function(x) x %in% df_RPM_long_PHAS$sequence)

nb_PHAS <- lapply(list_unique_sRNAs_PHAS, sum)

nb_total <- lapply(list_unique_sRNAs_21nt, length)

(unlist(nb_PHAS)/unlist(nb_total))*100
```

           F5        F6        F7        F8        F9        SC    pollen 
    0.3788049 0.3815944 0.3154980 0.3904879 0.1980376 0.4557040 0.7712154 

## Proportion for 24-nt sRNAs mapping at 21-PHAS

Since it seems 24-nt are enriched in vesicles compared to 21-nt, maybe
there is a size-specificity. Look for 24-nt mapping 21-PHAS and check
their relative abundance

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs_24nt, function(x) x %in% df_RPM_long_PHAS$sequence)

nb_PHAS <- lapply(list_unique_sRNAs_PHAS, sum)

nb_total <- lapply(list_unique_sRNAs_24nt, length)

(unlist(nb_PHAS)/unlist(nb_total))*100
```

            F5         F6         F7         F8         F9         SC     pollen 
    0.04701642 0.05181388 0.05109731 0.06282005 0.05204945 0.05365218 0.06443421 

``` r
library(GeneOverlap)

print("Test F5")

overlap <- newGeneOverlap(list_unique_sRNAs_PHAS$F5,list_unique_sRNAs_PHAS$SC, genome.size=nb_unique_sRNAs_PHAS)
testGeneOverlap(overlap)

print("Test F6")

overlap <- newGeneOverlap(list_unique_sRNAs_PHAS$F6,list_unique_sRNAs_PHAS$SC, genome.size=nb_unique_sRNAs_PHAS)
testGeneOverlap(overlap )

print("Test F7")

overlap <- newGeneOverlap(list_unique_sRNAs_PHAS$F7,list_unique_sRNAs_PHAS$SC, genome.size=nb_unique_sRNAs_PHAS)
testGeneOverlap(overlap )

print("Test F8")

overlap <- newGeneOverlap(list_unique_sRNAs_PHAS$F8,list_unique_sRNAs_PHAS$SC, genome.size=nb_unique_sRNAs_PHAS)
testGeneOverlap(overlap)

print("Test F9")

overlap <- newGeneOverlap(list_unique_sRNAs_PHAS$F9,list_unique_sRNAs_PHAS$SC, genome.size=nb_unique_sRNAs_PHAS)
testGeneOverlap(overlap )
```

    [1] "Test F5"
    GeneOverlap object:
    listA size=721
    listB size=123
    Intersection size=47
    Overlapping p-value=1
    Jaccard Index=0.1
    [1] "Test F6"
    GeneOverlap object:
    listA size=291
    listB size=123
    Intersection size=29
    Overlapping p-value=0.48
    Jaccard Index=0.1
    [1] "Test F7"
    GeneOverlap object:
    listA size=255
    listB size=123
    Intersection size=31
    Overlapping p-value=0.091
    Jaccard Index=0.1
    [1] "Test F8"
    GeneOverlap object:
    listA size=173
    listB size=123
    Intersection size=26
    Overlapping p-value=0.011
    Jaccard Index=0.1
    [1] "Test F9"
    GeneOverlap object:
    listA size=61
    listB size=123
    Intersection size=12
    Overlapping p-value=0.012
    Jaccard Index=0.1

## Cleaveland analysis 21-nt phasiRNAs

``` r
df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs$pollen <- NULL

nb_unique_sRNAs <- length(unique((unlist(list_unique_sRNAs))))

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs, function(x) x[x %in% df_RPM_long_PHAS$sequence])

list_unique_sRNAs_PHAS_21nt <- lapply(list_unique_sRNAs_PHAS, function(x) x[nchar(x)=="21"])

length(unique(unlist(list_unique_sRNAs_PHAS_21nt)))
# 451

list_unique_sRNAs_PHAS_21nt_vesicles <- list_unique_sRNAs_PHAS_21nt
list_unique_sRNAs_PHAS_21nt_vesicles$SC <- NULL

# How many sRNAs in vesicles
length(unique(unlist(list_unique_sRNAs_PHAS_21nt_vesicles)))
# 426

length(intersect(list_unique_sRNAs_PHAS_21nt$SC, unique(unlist(list_unique_sRNAs_PHAS_21nt_vesicles))))
# 34
```

I can first check what map PC genes, then run Cleaveland on these

``` r
list_sRNA_21nt <- unique(unlist(list_unique_sRNAs_PHAS_21nt))
# 451

# Export in fasta format
make_fasta(list_sRNA_21nt, path_output = "data/list_sRNA_451_21nt_21PHAS.fa")
```

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/degradome/cleaveland_analysis/PHAS21_analysis

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

dos2unix list_sRNA_451_21nt_21PHAS.fa

# Path UNITAS gene-mapped sRNAs

sRNA_genes="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/unitas_output_4M/fasta/unitas.protein_coding.fas"

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index_exon_intron/exon" 
bowtie -a -S -l 21 -n 2 -x $index --threads 8 -f list_sRNA_451_21nt_21PHAS.fa | \
  samtools sort | samtools view -F 4 -b -o list_sRNA_451_21nt_21PHAS.bam -
  
# reads processed: 451
# reads with at least one alignment: 100 (22.17%)
# reads that failed to align: 351 (77.83%)

# back to fasta

samtools view -b list_sRNA_451_21nt_21PHAS.bam | samtools bam2fq | \
seqkit fq2fa - -o list_sRNA_451_21nt_21PHAS_mapped.fa

# Collapse

cat list_sRNA_451_21nt_21PHAS_mapped.fa | ~/bin/fastx_toolkit/fastx_collapser -o list_sRNA_451_21nt_21PHAS_mapped.collapsed.fa

# 100 sequences retrieved
file                                           format  type  num_seqs  sum_len  min_len  avg_len  max_len
list_sRNA_451_21nt_21PHAS_mapped.collapsed.fa  FASTA   DNA        100    2,100       21       21       21

# Run that on Asus
```

### Run cleaveland

``` bash
# Do on ASUS (because HPC misses perl libraries)
conda activate bioinfo

perl ~/bin/CleaveLand4/CleaveLand4.pl -d SRR28009042.trimmed.fasta_dd.txt -u list_sRNA_451_21nt_21PHAS_mapped.collapsed.fa -o PHAS21_analysis -t > list_sRNA_451_21nt_21PHAS_mapped.collapsed.results.txt
```

### Process in R

``` r
# Get significant hits
df_cleaveland_raw <- read.delim("data/cleaveland_analysis/PHAS21_analysis/list_sRNA_451_21nt_21PHAS_mapped.collapsed.results.txt", header=TRUE, skip = 8)

# Retrieve query sRNAs and target region from column "Sequence"
df_cleaveland <- df_cleaveland_raw %>% 
  separate(Sequence, c("target_seq", "query_seq"),sep = "&", remove=F)

# Change Us to Ts
df_cleaveland$target_seq <- gsub("U", "T", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("U", "T", df_cleaveland$query_seq)

# Remove hyphens from sequences (prevent querying afterwards)
df_cleaveland$target_seq <- gsub("-", "", df_cleaveland$target_seq)
df_cleaveland$query_seq <- gsub("-", "", df_cleaveland$query_seq)

# Get unique geneID
df_cleaveland <- df_cleaveland %>% 
  separate(Transcript, c("geneID", "Tnum"),sep = "_", remove = F)


df_cleaveland_cleaned <- df_cleaveland %>% filter(DegradomePval < 0.05) %>%
  filter(DegradomeCategory %in% c("0","1"))

# Number of genes targeted
length(unique(df_cleaveland_cleaned$geneID))
# 9 hits

# Number of sRNAs overlapping target genes
length(unique(df_cleaveland_cleaned$query_seq))
# 7

writeLines(unique(df_cleaveland_cleaned$geneID))
```

Zm00001eb043380 Zm00001eb100010 Zm00001eb116570 Zm00001eb163320
Zm00001eb223980 Zm00001eb233060 Zm00001eb259210 Zm00001eb283060
Zm00001eb327330

Get back plots for these 7 genes

``` r
write(df_cleaveland_cleaned$Tplot_file_path, "data/cleaveland_analysis/PHAS21_analysis/list_plots_sig.txt")
```

``` bash

sed -i "s/PHAS21_analysis\/\//plots\//g" list_plots_sig.txt

mkdir plots_selections

while read i; do
cp $i plots_selections
done < list_plots_sig.txt
```

Visual inspection, two sRNAs show convincing peaks: 88-1
(GGTTATGATGGAGATGAGTTT) and 33-5

``` bash
grep "88-1" -A1 list_sRNA_451_21nt_21PHAS_mapped.collapsed.fa
>88-1
GGTTATGATGGAGATGAGTTT

grep "33-5" -A1 list_sRNA_451_21nt_21PHAS_mapped.collapsed.fa
>33-5
ACCTTCGGAAGAGGAAGGCCC
```

### Check the expression of these 7 genes in Warman SC vs pollen

``` r
list_MPGs_AGPv4 <- read.table("data/warman_data/list_MPGs_AGPv4.txt", quote="\"", comment.char="")
# Only 37 hits

DEG_warman_AGPv4 <- read.delim("data/warman_data/DEG_warman_AGPv4.txt")

# Some genes have several entries because there are two comparisons: MP - MS and MP - SC
# MS: unicellular microspore
# MP: Mature pollen
# SC: Sperm cells

# Get APGv4 geneID from maizemine
genes_degradome <-c("Zm00001d044618","Zm00001d044619","Zm00001d044620","Zm00001d044621","Zm00001d044622","Zm00001d044623","Zm00001d044624","Zm00001d044625","Zm00001d044626","Zm00001d044627")

DEG_warman_AGPv4_subset <-  DEG_warman_AGPv4 %>% filter(gene %in% genes_degradome) %>% filter(sample_2 != "MS-genome")
```

Zm00001d044620 (Zm00001eb223980) more expressed in SC than in pollen

1.  

# TE analysis

## Mapping

Use the maizeTE02052020 fasta file used in UNITAS. The fasta file
contains 1477 entries.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs

module load gcc bowtie samtools

# Download B73 NAM5 TE annotation
wget https://raw.githubusercontent.com/oushujun/MTEC/master/maizeTE02052020

# I just need to add the prefix "TE|" so that Unitas 
# classifies the mapped sRNAs in the TE category
seqkit replace -p ^ -r "TE|" maizeTE02052020 > maizeTE02052020_renamed.fa

seqkit stats maizeTE02052020_renamed.fa
file                        format  type  num_seqs    sum_len  min_len  avg_len  max_len
maizeTE02052020_renamed.fa  FASTA   DNA      1,477  5,508,430       80  3,729.5   20,052

# Create bowtie indexes
bowtie-build -f maizeTE02052020_renamed.fa maizeTE02052020

srun -p scc-cpu --time=00:05:00 -c 16 --mem=20Gb bowtie -S -n 0 -l 37 maizeTE02052020 \
--threads 16 -f ../all_sRNAs_18_37nt.fa | samtools sort | \
samtools view -F4 -b -o all_sRNAs_18_37nt_TEs.bam -

# reads processed: 4116474
# reads with at least one alignment: 359956 (8.74%)
# reads that failed to align: 3756518 (91.26%)

# Make a fasta file
samtools view -b all_sRNAs_18_37nt_TEs.bam | samtools bam2fq | \
seqkit fq2fa - -o all_sRNAs_18_37nt_TEs.fa

# Create a dictionary (seq name and TE name
samtools view all_sRNAs_18_37nt_TEs.bam | cut -f1,3 > seq_2_TE.txt
cut -d'#' -f2 seq_2_TE.txt > family
cut -f2 seq_2_TE.txt | cut -d'|' -f2 | cut -d'#' -f1 > TE
cut -f1 seq_2_TE.txt > seq
paste seq TE family > seq_2_TE_family.txt
```

We have 359,956 sRNAs mapping Shujun Ou annotation. This annotation
contains TE and nonTE repeats.

``` r
df_RPM_long <-  readRDS("data/df_RPM_long.Rds")

# Import fasta
df_TEs <- fasta_to_df("data/all_sRNAs_18_37nt_TEs.fa")

# Import database
seq_2_TE_family <- read.delim("data/seq_2_TE_family.txt", header=FALSE)

colnames(seq_2_TE_family) <- c("id","TE","TE_family")

df_TEs_annotated <- merge.data.frame(df_TEs, seq_2_TE_family, by="id")

df_RPM_long_TEs <- merge(df_RPM_long, df_TEs_annotated, by="sequence")

df_RPM_long_TEs <- df_RPM_long_TEs %>% mutate_at(6:8, as_factor)

# Remove sRNAs mapping nonTE repeats
df_RPM_long_TEs_clean <- df_RPM_long_TEs %>% filter(!TE_family %in% c("Cent/CentC","knob/knob180","rDNA/spacer","subtelomere/4-12-1", "knob/TR-1")) %>% droplevels()

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_TEs_clean2 <- df_RPM_long_TEs_clean %>% filter(!sequence %in% list_rRF_tRF_sequences)

# Check now how many sequences map TEs
length(unique(df_RPM_long_TEs_clean2$sequence))
# 357515 (347537 w/o tRFs/rRFs)

saveRDS(df_RPM_long_TEs_clean2, "data/df_RPM_long_TEs.Rds")

df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")
```

347,537 sRNAs map TEs

``` r
TEs_seq <- as.vector(unique(df_RPM_long_TEs$sequence))
table(nchar(TEs_seq))
```

82125 22-nt sRNAs 120814 24-nt sRNAs.

Check in each sample

``` r
df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_TEs <- lapply(list_unique_sRNAs, function(x) x[x %in% df_RPM_long_TEs$sequence])

length(unique(unlist(list_unique_sRNAs_TEs)))
```

    $F5
    [1] 102823

    $F6
    [1] 37890

    $F7
    [1] 29997

    $F8
    [1] 19934

    $F9
    [1] 7882

    $SC
    [1] 16853

    $pollen
    [1] 222078

## Sequence diversity per tissue and size

### All sizes

``` r
df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")

df_RPM_long_sum <- df_RPM_long_TEs %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>%  
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of TE-mapped sRNAs") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sum_sRNA_TE_mapped.png)

### 18-25nt

``` r
df_RPM_long_sum %>%  filter(size %in% c("18","19","20","21","22","23","24","25")) %>% 
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping at TEs") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sum_sRNA_TE_mapped_18_25nt.png)

### 24-nt

``` r
df_RPM_long_sum %>% filter(size %in% c("24"))%>%
ggplot(aes(x = tissue, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
   scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("24-nt sRNAs mapping to TEs") +
  ylab("Number of sequences") +
  xlab("") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/sum_24nt_sRNA_TE_mapped.png)

## RPM per tissue

``` r
long_df_rpm_size <- df_RPM_long_TEs  %>%  group_by(size, sample, tissue) %>%  summarize(RPM_sum=sum(RPM), .groups='drop')

long_df_rpm_mean  <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_mean <- reorder_samples(long_df_rpm_mean)

ggplot(long_df_rpm_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("Abundance of sRNAs mapping at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_TEs_all_sizes.png)

``` r
long_df_rpm_size <- df_RPM_long_TEs %>% filter(size %in% c("18","19","20","21","22","23","24","25")) %>%  group_by(size, sample, tissue) %>%  summarize(RPM_sum=sum(RPM), .groups='drop')

long_df_rpm_mean  <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

long_df_rpm_mean <- reorder_samples(long_df_rpm_mean)

ggplot(long_df_rpm_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("Abundance of sRNAs mapping at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_TEs.png)

### log2 transformation

``` r
df_RPM_long_TEs$logRPM <- log2(df_RPM_long_TEs$RPM+1)

df1 <- df_RPM_long_TEs %>% filter(size %in% c("18","19","20","21","22","23","24","25")) %>%  group_by(size, sample, tissue) %>%  summarize(RPM_sum=sum(logRPM), .groups='drop')

df2  <- df1 %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 <- reorder_samples(df2)

ggplot(df2, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge())  +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
     scale_fill_manual(values=col) +
   theme_bw() +
  ylab("log2(RPM+1)") +
  xlab("Size in nt") +
  ggtitle("RPM sRNA at TEs (log2 transformation)") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

``` r
col <- c("#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 %>% filter(tissue!="pollen") %>% filter(size %in% c("21","22","23","24")) %>%
ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("Size in nt") +
  ggtitle("RPM sRNAs at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_21_24nt_wo_pollen.png)

## TE analysis per TE family

### Number sequence per family

#### 21-24-nt

``` r
df_RPM_long_sum <- df_RPM_long_TEs %>% filter(RPM>0) %>% filter(size %in% c("21","22","23","24"))  %>% group_by(TE_family, tissue) %>% summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum$TE_family <- as.character(df_RPM_long_sum$TE_family)

df_RPM_long_sum %>% 
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Number of 21-24-nt sRNAs mapping at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_21_24nt_per_TE_family.png)

``` r
# Keep famililes with miRNA with RPM > 10
list_family_to_keep <- unlist(as.vector(df_RPM_long_sum %>% filter(n_sum > 1000) %>% dplyr::select(TE_family) %>% unique()))

df_RPM_long_sum %>% filter(TE_family %in% list_family_to_keep) %>%
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Number of of 21-24-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_21_24nt_per_TE_family_filter_low.png)

#### 24-nt

``` r
df_RPM_long_sum <- df_RPM_long_TEs %>% filter(RPM>0) %>% filter(size == 24)  %>% group_by(TE_family, tissue) %>% 
  summarize(n_sum=sum(n()), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum$TE_family <- as.character(df_RPM_long_sum$TE_family)

df_RPM_long_sum %>% 
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Number of 24-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_24nt_per_TE_family.png)

``` r
# Keep famililes with miRNA with RPM > 10
list_family_to_keep <- unlist(as.vector(df_RPM_long_sum %>% filter(n_sum > 1000) %>% dplyr::select(TE_family) %>% unique()))

df_RPM_long_sum %>% filter(TE_family %in% list_family_to_keep) %>%
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("Size in nt") +
  ggtitle("Number of of 24-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

#### 22-nt

``` r
df_RPM_long_sum <- df_RPM_long_TEs %>% filter(RPM>0) %>% filter(size == 22)  %>% group_by(TE_family, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum$TE_family <- as.character(df_RPM_long_sum$TE_family)

df_RPM_long_sum %>% 
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Number of 22-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/nb_22nt_per_TE_family.png)

``` r
# Keep famililes with miRNA with RPM > 10
list_family_to_keep <- unlist(as.vector(df_RPM_long_sum %>% filter(n_sum > 1000) %>% select(TE_family) %>% unique()))

df_RPM_long_sum %>% filter(TE_family %in% list_family_to_keep) %>%
ggplot(aes(x = TE_family, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("Number of sequences") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("Size in nt") +
  ggtitle("Number of of 22-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### RPM per TE family

#### 21-24nt

``` r
df_RPM_long_TEs_24nt <- df_RPM_long_TEs %>% filter(size %in% c("21","22","23","24")) 

df1 <- df_RPM_long_TEs_24nt %>% group_by(TE_family, sample, tissue) %>% summarize(RPM_sum=sum(RPM),.groups='drop')

df2  <- df1 %>% group_by(TE_family, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 <- reorder_samples(df2)

df2$TE_family <- as.character(df2$TE_family)

df2%>%
ggplot(aes(x = TE_family, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Abundance of 21-24-nt sRNAs mapping at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_21_24nt_per_TE_family.png)

``` r
list_family_to_keep <- unlist(as.vector(df_RPM_long_sum %>% filter(n_sum > 1000) %>% dplyr::select(TE_family) %>% unique()))

df2 %>% filter(TE_family %in% list_family_to_keep) %>%
ggplot(aes(x = TE_family, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Abundance of 21-24-nt sRNAs mapping at TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_21_24nt_per_TE_family_filter_low.png)

#### 24-nt

``` r
df_RPM_long_TEs_24nt <- df_RPM_long_TEs %>% filter(size == 24) 

df1 <- df_RPM_long_TEs_24nt %>% group_by(TE_family, sample, tissue) %>% summarize(RPM_sum=sum(RPM),.groups='drop')

df2  <- df1 %>% group_by(TE_family, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df2 <- reorder_samples(df2)

df2$TE_family <- as.character(df2$TE_family)

df2%>%
ggplot(aes(x = TE_family, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
    scale_fill_manual(values=col) +
   theme_bw() +
  ylab("RPM") +
  theme(axis.text.x = element_text(angle=45, hjust=1)) +
  xlab("TE family") +
  ggtitle("Abundance of 24-nt sRNAs mapping TEs") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

![](images/RPM_24nt_per_TE_family.png)

1.  

# TraPR pollen

Mature B73 pollen was collected, put flash-frozen in liquid nitrogen and
stored at -80°C. An aliquot of 23 mg of frozen pollen was ground for 2
min at 30 Hz in a 2 ml centrifuge tube containing one 2 mm glass bead
using a Retch Mill. The isolation of RISC-bound sRNAs was performed
using the TraPR Small RNA Isolation kit with modifications (Lexogen,
\#128.24). The pollen powder was mixed by vortexing with 300 ul of TLB
buffer. Mix of the clarified lysate to the resin was performed by
vortexing. Instead of eluting precipitated RNA into elution buffer at
the last step, the pellet was resuspended directly in the adapter
ligation buffer at the first step of the sRNA-seq library protocol
(NEBNext small RNA kit, cat. No. E7300, NEB) using 5-fold reduction in
reagent volumes. 15 cycles of PCR amplification were used for library
amplification and the library was sequenced on the MGISEQ-2000 (BGI) in
single-end 50 bp mode.

15M reads obtained (SE50).

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/TraPR_pollen

cp /mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/BGI_data/F24A910000280_LIBdyjmR_sRNA_maize/pollen_TraPR/pollen_TraPR_L1_1.fq.gz pollen_TraPR.fq.gz

seqkit stats pollen_TraPR.fq.gz

file                                                                                                                                    format  type    num_seqs      sum_len  min_len  avg_len  max_len
pollen_TraPR.fq.gz  FASTQ   DNA   15,682,081  784,104,050       50       50       50
```

## Trimming

Although I could keep reads up to 47 nt because I used the NEB kit to
generate these libraries, I keep only up to 37-nt to make the comparison
similar to the SmallSeq data (10-nt UMI reduces the possible length of
sRNAs considering a minimum overlap with the 3’ adapter of 3-nt, default
in cutadapt).

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/TraPR_pollen

module load apptainer/1.3.4

app_shortcut="apptainer run --bind /mnt/ceph-hdd/projects/scc_uanp_scholten/data/ngs_data/BGI_data/F24A910000280_LIBdyjmR_sRNA_maize /sw/container/bioinformatics/cutadapt-5.0.sif"

$app_shortcut cutadapt -j 0 -a agatcggaagagcacacgtct --discard-untrimmed pollen_TraPR.fq | $app_shortcut cutadapt -j 0 -m 18 -M 37 -o pollen_TraPR.trimmed.fq -
```

## Mapping

``` bash

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

srun -p scc-cpu -c 8 bowtie -S -v 0 -x $index --threads 8 -q pollen_TraPR.trimmed.fq | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR.bam -

# reads processed: 14968018
# reads with at least one alignment: 10138627 (67.74%)
# reads that failed to align: 4829391 (32.26%)

# Map allowing two mismatches
srun -p scc-cpu -c 8 bowtie -S -v 2 -x $index --threads 8 -q pollen_TraPR.trimmed.fq.gz | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR.v2.bam -

# reads processed: 14960526
# reads with at least one alignment: 14775460 (98.76%)
# reads that failed to align: 185066 (1.24%)
Reported 14775460 alignments


# Convert mapped reads to fasta
#samtools fasta -F 4 mapped/pollen_TraPR.bam > mapped/fasta/pollen_TraPR.fa
```

### 3p mismatches

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/TraPR_pollen/

ref="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa"

srun -p scc-cpu bash /user/zicola/u14929/SCRIPTS/diverse/3p_mismatch_identification/summary_3p_end.sh $ref pollen_TraPR.v2.bam 

wc -l pollen_TraPR.tsv
3614512 pollen_TraPR.tsv

3614512/14775460
[1] 0.2446294
```

About 25% of the non-collapsed mapped reads have a non-templated 3’ end.

``` bash

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

srun -p scc-cpu -c 8 bowtie -S -v 2 -x $index --threads 8 -q pollen_TraPR.trimmed.fq | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR.v2.bam -
```

Do on collapsed data

``` bash

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

srun -p scc-cpu -c 8 bowtie -S -v 2 -x $index --threads 8 -f pollen_TraPR.trimmed.collapsed.fa | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR.bam -

# reads processed: 5418796
# reads with at least one alignment: 5279210 (97.42%)
# reads that failed to align: 139586 (2.58%)

# 3p call
cd mapped

module purge
module load gcc miniforge3

ref="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa"

srun -p scc-cpu bash /user/zicola/u14929/SCRIPTS/diverse/3p_mismatch_identification/summary_3p_end.sh $ref pollen_TraPR.bam 

wc -l 
wc -l pollen_TraPR.tsv
1565530 pollen_TraPR.tsv


1565530/5279210
0.2965463
```

About 29% of the collapsed mapped reads have a non-templated 3’ end.

``` bash

seqkit seq -m 18 -M 37 pollen_TraPR.trimmed.fq > pollen_TraPR.trimmed.18-37nt.fq
file                             format  type    num_seqs      sum_len  min_len  avg_len  max_len
pollen_TraPR.trimmed.18-37nt.fq  FASTQ   DNA   14,960,526  347,061,044       18     23.2       37


bowtie -S -v 0 -x $index --threads 8 -q pollen_TraPR.trimmed.18-37nt.fq | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR_18_37nt_v0.bam -

# reads processed: 14960526
# reads with at least one alignment: 10134177 (67.74%)
# reads that failed to align: 4826349 (32.26%)


bowtie -S -v 2 -x $index --threads 8 -q pollen_TraPR.trimmed.18-37nt.fq | \
  samtools sort | samtools view -b -o mapped/pollen_TraPR_18_37nt_v2.bam -
  
  # reads processed: 14960526
# reads with at least one alignment: 14775460 (98.76%)
# reads that failed to align: 185066 (1.24%)
```

Mapping on collapsed data

``` r
seqkit fq2fa pollen_TraPR.trimmed.18-37nt.fq > pollen_TraPR.trimmed.18-37nt.fa


~/bin/fastx_toolkit/fastx_collapser -i pollen_TraPR.trimmed.18-37nt.fa -o pollen_TraPR.trimmed.18-37nt.collapsed.fa

seqkit stats pollen_TraPR.trimmed.18-37nt*fa

file                                       format  type    num_seqs      sum_len  min_len  avg_len  max_len
pollen_TraPR.trimmed.18-37nt.collapsed.fa  FASTA   DNA    5,418,796  124,635,076       18       23       37
pollen_TraPR.trimmed.18-37nt.fa            FASTA   DNA   14,960,526  347,061,044       18     23.2       37


index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

bowtie -S -v 0 -x $index --threads 8 -f pollen_TraPR.trimmed.18-37nt.collapsed.fa > /dev/null
# reads processed: 5418796
# reads with at least one alignment: 2998719 (55.34%)
# reads that failed to align: 2420077 (44.66%)

bowtie -S -v 2 -x $index --threads 8 -f pollen_TraPR.trimmed.18-37nt.collapsed.fa > /dev/null
# reads processed: 5418796
# reads with at least one alignment: 5279210 (97.42%)
# reads that failed to align: 139586 (2.58%)
```

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/TraPR_pollen

srun -p scc-cpu --time=02:00:00 --mem=12G --pty -n 1 -c 1 bash

index="/mnt/ceph-hdd/projects/scc_uanp_scholten/data/databases/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

module load gcc samtools bowtie

bowtie -S -v 2 -x $index --threads 1 -q pollen_TraPR.trimmed_o5.fq | \
  samtools sort | samtools view -F 4 -b -o mapped/pollen_TraPR_o5.bam -

# reads processed: 14966408
# reads with at least one alignment: 14780794 (98.76%)
# reads that failed to align: 185614 (1.24%)

samtools index mapped/pollen_TraPR_o5.bam

# Compare with mapping rate when -v 0
bowtie -S -v 0 -x $index --threads 1 -q pollen_TraPR.trimmed_o5.fq | \
  samtools sort | samtools view -F 4 -b -o mapped/pollen_TraPR_o5_v0.bam -

# reads processed: 14966408
# reads with at least one alignment: 10137796 (67.74%)
# reads that failed to align: 4828612 (32.26%)
```

The mapping rate with 2 mismatches is about 98% but only 68% when
allowing no mismatches. The value is the same than when trimming with
only 3 nt adapter sequence and restrict to 18-37-nt analysis

Redo mapping but restrict to 18-37 nt sRNAs to compare

``` bash
```

## Format

``` bash
# Collapse fasta files
for i in *fa; do
  ~/bin/fastx_toolkit/fastx_collapser -i $i -o collapsed/${i%%.*}.fa &
done

seqkit stats pollen_TraPR.fa
file             format  type   num_seqs     sum_len  min_len  avg_len  max_len
pollen_TraPR.fa  FASTA   DNA   2,998,719  68,805,644       18     22.9       37

# Format and sort data by sequence name
for i in *.fa; do
  prefix=$(basename ${i%%.*})
  awk -v RS='\n>' -v ORS='\n>' -v OFS='' -F'\n' '{$1=$1 "\t"}1' $i | \
          awk 'BEGIN {FS = "-"}{print $2}' | awk '{print $2"\t"$1}' | \
          sed '$ d' | sort -k1,1  > formated/${prefix}.txt
done
```

## Merge with previous sRNA data

``` bash


cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/mapped/fasta/collapsed/formated/with_TraPR

cp /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA_TraPR/mapped/fasta/collapsed/formated/pollen_TraPR.txt pollen-trapr.txt


# Convert underscore in hyphens so they suffix stay in the header
rename "_" "-" *txt

# specific the absolute path (. for current directory creates a bug). 
# Don't forget the final slash

# Load java
module load openjdk/17.0.11_9

directory="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/mapped/fasta/collapsed/formated/with_TraPR/"

java -jar /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/scripts/GenerateDatasetJoinShellScript/dist/GenerateDatasetJoinShellScript.jar \
    -fileEnding txt -directory $directory

# Remove txt suffix that are added in header of the file
sed -i 's/\.txt//g' header.csv

bash merge_datasets.sh
```

``` bash

wc -l merged_dataset.csv
# 6793132

# I need to remove the name of the first column (sequence)
sed -i 's/sequence//' header.csv

# Put back underscores in header
sed -i 's/-/_/g' header.csv

# Add header
cat header.csv merged_dataset.csv > cts_with_header.txt

# Convert in dos to process in Rstudio in Windows
unix2dos cts_with_header.txt

mv cts_with_header.txt cts_with_header_with_trapr.txt

cut -d' ' -f1 merged_dataset.csv > all_sRNAs_18_37nt_with_trapr.txt

 wc -l all_sRNAs_18_37nt_with_trapr.txt
6793132 all_sRNAs_18_37nt_with_trapr.txt
```

``` r
all_sRNAs_18_37nt <- read.table("data/all_sRNAs_18_37nt_with_trapr.txt", quote="\"", comment.char="")

make_fasta(vector_sequence = all_sRNAs_18_37nt$V1, path_output = "data/all_sRNAs_18_37nt_with_trapr.fa")
```

## PCA small RNA expression (Fig. 4A)

``` r
# Import the cts matrix (not gene name is now the row name => required)
cts <- read.table("data/cts_with_header_with_trapr.txt", header=TRUE, row.names=1, check.names = FALSE)

# Create a more compact R object
saveRDS(cts,"data/cts_with_trapr.Rds")

cts <- readRDS("data/cts_with_trapr.Rds")

# Upload the coldata file
coldata <- read.table("data/coldata.txt", header=T)

coldata_new <- rbind(coldata, c("pollen_trapr","pollen_trapr"))

coldata <- coldata_new

# Convert the variables into factors
col_names <- names(coldata)
coldata[,col_names] <- lapply(coldata[,col_names] , factor)

### Check that sample names match in both files
all(colnames(cts) == coldata$sample)
```

``` r
# Create a DESeqDataSet object
dds <- DESeqDataSetFromMatrix(countData = cts,
                              colData = coldata,
                              design= ~tissue)

# Variance stabilizing transformation
vsd <- vst(dds, blind=FALSE)

# Create PCA
pcaData <- plotPCA(vsd, intgroup=c("sample", "tissue"), returnData=TRUE)

# Get percentage variation
percentVar <- round(100 * attr(pcaData, "percentVar"))

p <- ggplot(pcaData, aes(PC1, PC2, color=tissue)) +  
  xlab(paste0("PC1: ",percentVar[1],"% variance")) + 
  ylab(paste0("PC2: ",percentVar[2],"% variance")) +  
  theme_bw() +  
  ggtitle("PCA sRNA expression") + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5))

p + geom_point(size = 3)
```

## RPM analysis

``` r
m_cts <- as.matrix(cts)

# RPM normalize by dividing each value by the sum of the column and multiply by 1e6
rpm <- sweep(m_cts, 2, colSums(m_cts),`/`)
rpm <- rpm * 1e6

# Check, every column should sum to 1e6
colSums(rpm)
# 1e6

# Turn into dataframe
df_RPM <- as.data.frame(rpm)

# Put seq as variable and add size variable
df_RPM <- df_RPM %>% rownames_to_column(var="sequence")
df_RPM$size <- nchar(df_RPM$sequence)

# Set size and sequence as factor
df_RPM$size <- as.factor(df_RPM$size)
df_RPM$sequence <- as.factor(df_RPM$sequence)

df_RPM <- df_RPM %>% relocate(size, .after=sequence)

saveRDS(df_RPM, "data/df_RPM_with_trapr.Rds")

# Turn into a long list

# Move to long list
df_RPM_long <- df_RPM %>% gather(sample, RPM, F5_rep1:pollen_trapr)

# sample as factor
df_RPM_long$sample <- as.factor(df_RPM_long$sample)

# Create a factor tissue

tissue <- c(rep("F5",20379396),rep("F6",20379396),rep("F7",20379396),rep("F8",20379396),rep("F9",20379396),rep("SC",20379396),rep("pollen",20379396),rep("pollentrapr",6793132))

df_RPM_long$tissue <- tissue
df_RPM_long$tissue <- as.factor(df_RPM_long$tissue)

# Save object
saveRDS(df_RPM_long, "data/df_RPM_long_with_trapr.Rds")
```

### sRNA expression overview

``` r
df_RPM_long <- readRDS("data/df_RPM_long_with_trapr.Rds")


long_df_rpm_size <- df_RPM_long %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), nb_sequence=n(), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size$tissue <- as.factor(long_df_rpm_size$tissue)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), ngroup=n(), sd=sd(RPM), .groups='drop')


ggplot(long_df_rpm_size_mean, aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("sRNA expression profile") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

``` r
long_df_rpm_size_mean %>% filter(tissue %in% c("pollen","pollentrapr")) %>% ggplot(aes(x = size, y = RPM_mean, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)
  ) +
  theme_bw() +
  ylab("RPM") +
  xlab("Size in nt") +
  ggtitle("sRNA expression profile") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### Sequence diversity

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_RPM_long_sum <- df_RPM_long %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

df_RPM_long_sum %>% 
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  theme_bw() +
  ggtitle("sRNA sequence diversity") +
  ylab("Number of sRNAs") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

``` r
df_RPM_long_sum %>% filter(tissue %in% c("pollen","pollentrapr")) %>%
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  theme_bw() +
  ggtitle("sRNA sequence diversity") +
  ylab("Number of sRNAs") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

## UNITAS

``` bash
# Rename headers of input fasta file with a running number to avoid issue with UNITAS
seqkit replace -p .+ -r "seq_{nr}" pollen_TraPR.fa > pollen_TraPR.renamed.fa

# Run Unitas
perl unitas_1.9.1.pl -input pollen_TraPR.renamed.fa \
    -refseq maizeTE02052020_renamed.fa -species Zea_mays
```

### R plotting

#### Integrate output UNITAS into a R dataframe

``` r
df_RPM_long <- readRDS("data/df_RPM_long_with_trapr.Rds")

df_RPM_long_pollen <- df_RPM_long %>% filter(tissue=="pollentrapr")

# Fasta output of UNITAS
df_rRFs <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.rRNA.fas")
df_PC_genes <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.protein_coding.fas")
df_TEs_unitas <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.TE.fas")
df_tRFs_unitas <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.tRNA.fas")

df_RPM_long_unitas <- df_RPM_long_pollen %>%
  mutate(category = ifelse((sequence %in% df_tRFs_unitas$sequence),
    "tRNA", ifelse((sequence %in% df_rRFs$sequence), "rRNA",
      ifelse((sequence %in% df_PC_genes$sequence), "PC_genes",
        ifelse((sequence %in% df_TEs_unitas$sequence), "TEs", "others")
      )
    )
  ))

df_RPM_long_unitas$category <- as.factor(df_RPM_long_unitas$category)
```

#### Sequence diversity per category

``` r
df_RPM_long_unitas_sum <- df_RPM_long_unitas %>% filter(RPM>0) %>% group_by(category, tissue) %>% summarize(n_sum=n_distinct(sequence), .groups='drop')

col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

# Order categories
df_RPM_long_unitas_sum$category <- 
  factor(df_RPM_long_unitas_sum$category, levels = c("rRNA", "tRNA", "PC_genes", "TEs", "others"))

ggplot(df_RPM_long_unitas_sum, aes(x = tissue, y=n_sum, fill=category)) + 
  geom_bar(stat = "identity") +
  theme_bw() + 
  scale_fill_manual(values=col) +
  ylab("Number of sRNAs") + 
  xlab("") + 
  ggtitle("sRNA sequence diversity") + 
  theme(plot.title = element_text(hjust = 0.5))  + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  scale_y_continuous(labels = scales::comma_format()) 
```

#### Expression per category

``` r
df_RPM_long_unitas_sum <- df_RPM_long_unitas %>% group_by(category, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df_RPM_long_unitas_mean  <- df_RPM_long_unitas_sum %>% group_by(category, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# Order categories

col <-c("#7b3294","#c2a5cf","#a6dba0","#008837","gray")

# Order categories
df_RPM_long_unitas_mean$category <- 
  factor(df_RPM_long_unitas_mean$category, levels = c("rRNA", "tRNA", "PC_genes", "TEs", "others"))


ggplot(df_RPM_long_unitas_mean, aes(x = tissue, y=RPM_mean, fill=category)) + 
  geom_bar(stat = "identity") +
  theme_bw() + 
  scale_fill_manual(values=col) +
  ylab("RPM") + 
  xlab("") + 
  ggtitle("sRNA expression per category") + 
  theme(plot.title = element_text(hjust = 0.5))  + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  scale_y_continuous(labels = scales::comma_format())
```

## Check for miRNAs

``` r
all_sRNAs_18_37nt <- read.table("data/all_sRNAs_18_37nt_with_trapr.txt", quote="\"", comment.char="")

df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")

sum(all_sRNAs_18_37nt$V1 %in% df_miRNA$sequence)
# 55

df_miRNA_pollen <- df_miRNA %>% filter(sequence %in% all_sRNAs_18_37nt$V1)

# Unique seq
length(unique(df_miRNA_pollen$sequence))
# 55
```

``` r
df_RPM_long <- readRDS("data/df_RPM_long_with_trapr.Rds")


df_miRNA$size <- nchar(df_miRNA$sequence)

df_miRNA$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA$id)

# Keep only one entry by sequence
df_miRNA_RPM_annotated <- merge(df_RPM_long, df_miRNA, by="sequence")

df_miRNA_RPM_annotated$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA_RPM_annotated$id)
#df_miRNA_RPM_annotated$miR_family <- str_extract(df_miRNA_RPM_annotated$id, "miR[0-9]+")

df_miRNA_RPM_annotated_dup_removed <- df_miRNA_RPM_annotated %>% dplyr::select(sequence, RPM, sample, tissue, miR_family) %>% unique()

df_miRNA_unique <- df_miRNA_RPM_annotated_dup_removed %>% select(sequence) %>% unique()
# 55 miRNAs identified

#make_fasta(vector_sequence = as.vector(df_miRNA_unique$sequence), path_output = "data/annotated_sRNAs/miRNA.fa")

df1 <- df_miRNA_RPM_annotated_dup_removed %>% group_by(miR_family, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(miR_family, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# Create family by splitting miRNA name
df_miRNA_RPM_annotated_high <- df_miRNA_RPM_annotated %>% filter(RPM>150)


# Keep famililes with miRNA with RPM > 10
list_family_to_keep <- unlist(as.vector(df2 %>% filter(RPM_mean > 10) %>% select(miR_family) %>% unique()))


df_miRNA_RPM_annotated_high %>% filter(miR_family %in% list_family_to_keep) %>% 
ggplot(aes(x = tissue, y = RPM_mean, fill = miR_family)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  geom_errorbar(aes(ymin = RPM_mean - sd, ymax = RPM_mean + sd),
    width = .5,
    position = position_dodge(.9)) +
  theme_bw() +
  ylab("RPM") +
  ggtitle("miRNA abundance") + 
   theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

## Intersect with Trizol data

``` r
# Get sRNAs present in TraPR pollen sample
df_RPM_long <- readRDS("data/df_RPM_long_with_trapr.Rds")

seq_pollen_trapr <- df_RPM_long %>% filter(tissue=="pollentrapr") %>% filter(RPM>0) %>% pull(sequence) %>% as.character()

# 2,998,719 sequences

saveRDS(seq_pollen_trapr, "data/seq_pollen_trapr.Rds")

# Remove the fragments

df_rRFs <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.rRNA.fas")
df_tRFs_unitas <- fasta_to_df("data/unitas/unitas_ouput_pollen_trapr/fasta/unitas.tRNA.fas")

seq_fragment <- unique(c(df_rRFs$sequence,df_tRFs_unitas$sequence))

seq_pollen_trapr <- readRDS("data/seq_pollen_trapr.Rds")
# 60192

seq_pollen_trapr_wo_tRF_rRF <- setdiff(seq_pollen_trapr, seq_fragment)
# 2,938,527

# 2998719-2938527 = 60192

saveRDS(seq_pollen_trapr_wo_tRF_rRF, "data/seq_pollen_trapr_wo_tRF_rRF.Rds")
```

Intersect

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs[[i]], seq_pollen_trapr_wo_tRF_rRF, 6e6)
  print(overlap)
}
```

``` r
list_overlapping <- list()

for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  list_overlapping[[i]] <- intersect(list_unique_sRNAs[[i]], seq_pollen_trapr_wo_tRF_rRF)
}

# Size distribution in each intersect

lapply(list_overlapping, function(x) hist(nchar(x)))
```

Compare to distri global

``` r
lapply(list_unique_sRNAs, function(x) hist(nchar(x)))
```

### Nucleotide composition

Check nucleotide composition for intersect vs all

``` r
plot_nucleotide_composition(list_unique_sRNAs$pollen[nchar(list_unique_sRNAs$pollen)==24])
```

``` r
plot_nucleotide_composition(seq_pollen_trapr_wo_tRF_rRF[nchar(seq_pollen_trapr_wo_tRF_rRF)==24])
```

``` r
hist(nchar(seq_pollen_trapr_wo_tRF_rRF))
```

``` r
hist(nchar(list_unique_sRNAs$pollen))
```

``` r
plot_nucleotide_composition(list_unique_sRNAs$F5[nchar(list_unique_sRNAs$F5)==24])


plot_nucleotide_composition(list_overlapping$F5[nchar(list_overlapping$F5)==24])



plot_nucleotide_composition(list_unique_sRNAs$pollen[nchar(list_unique_sRNAs$pollen)==24])


plot_nucleotide_composition(list_overlapping$pollen[nchar(list_overlapping$pollen)==24])


plot_nucleotide_composition(list_unique_sRNAs$SC[nchar(list_unique_sRNAs$SC)==24])


plot_nucleotide_composition(list_overlapping$SC[nchar(list_overlapping$SC)==24])
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_overlapping[[i]][nchar(list_overlapping[[i]])==24], title = i))
}
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_unique_sRNAs[[i]][nchar(list_unique_sRNAs[[i]])==24], title = i))
}
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_overlapping[[i]][nchar(list_overlapping[[i]])==21], title = i))
}
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_unique_sRNAs[[i]][nchar(list_unique_sRNAs[[i]])==21], title = i))
}
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_overlapping[[i]][nchar(list_overlapping[[i]])==23], title = i))
}
```

``` r
for (i in c("F5","F6","F7","F8","F9","SC","pollen")){
  print(plot_nucleotide_composition(list_unique_sRNAs[[i]][nchar(list_unique_sRNAs[[i]])==23], title = i))
}
```

1.  

## Notes

I did not upload all files mentioned in this script on GitHub due to the
space restrictions. However, all these files can be generated starting
from the raw fastq files available on NCBI and the maize annotations
files available on [maizeGDB](https://www.maizegdb.org/).

## Authors

- **Johan Zicola** - *Initial work* -
  [johanzi](https://github.com/johanzi)

## License

This project is licensed under the MIT License - see the
[LICENSE](LICENSE) file for details.
