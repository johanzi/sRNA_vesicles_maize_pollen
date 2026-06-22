Argonaute-containing Vesicles Shuttle Small RNAs in Zea mays pollen
================
Johan Zicola
2026-06-22 10:08:00

- [Software dependencies](#software-dependencies)
- [PATH HPC](#path-hpc)
- [R libraries](#r-libraries)
- [Data availability](#data-availability)
- [Softwares](#softwares)
- [sRNA analysis](#srna-analysis)
  - [Trimming](#trimming)
  - [Mapping](#mapping)
  - [Format data](#format-data)
  - [Merge data](#merge-data)
  - [PCA small RNA expression (Fig.
    4A)](#pca-small-rna-expression-fig-4a)
  - [Vesicle fractions only (Fig. 4B)](#vesicle-fractions-only-fig-4b)
  - [Reads per million analysis](#reads-per-million-analysis)
    - [sRNA expression overview (Fig.
      4C)](#srna-expression-overview-fig-4c)
    - [Vesicles only](#vesicles-only)
    - [Sequence diversity](#sequence-diversity)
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
  - [Mapping](#mapping-1)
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
- [Degradome analysis](#degradome-analysis)
  - [library structure](#library-structure)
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
    - [Mapping](#mapping-2)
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
- [MPG analysis](#mpg-analysis)
  - [MPG identification](#mpg-identification)
    - [Retrieve MPG coordinates in B73
      NAM5](#retrieve-mpg-coordinates-in-b73-nam5)
  - [GO annotation](#go-annotation)
  - [Check MPGs as DEGs in Warman’s
    data](#check-mpgs-as-degs-in-warmans-data)
  - [Check Zeng’s B73.all.csv](#check-zengs-b73allcsv)
  - [Expression in Warman et al 2020](#expression-in-warman-et-al-2020)
  - [DNA methylation at MPGs](#dna-methylation-at-mpgs)
  - [Test for differential methylation at
    MPGs](#test-for-differential-methylation-at-mpgs)
    - [Import cgmaptools files](#import-cgmaptools-files)
    - [Methylation difference 500 bp usptream
      TSS](#methylation-difference-500-bp-usptream-tss)
    - [Methylation difference at gene
      body](#methylation-difference-at-gene-body)
  - [Map all sRNAs on MPGs](#map-all-srnas-on-mpgs)
  - [Sequence diversity sRNAs mapping
    MPGs](#sequence-diversity-srnas-mapping-mpgs)
  - [RPM sRNAs mapping MPGs](#rpm-srnas-mapping-mpgs)
  - [Methylation at genes mapped by sRNAs that are in vesicle-SC
    intersect vs these that are not in the
    intersect](#methylation-at-genes-mapped-by-srnas-that-are-in-vesicle-sc-intersect-vs-these-that-are-not-in-the-intersect)
    - [Intersect genes (4118 genes)](#intersect-genes-4118-genes)
    - [Intersect only genes (33)](#intersect-only-genes-33)
    - [Not intersect genes (16901)](#not-intersect-genes-16901)
    - [Not intersect genes only
      (12816)](#not-intersect-genes-only-12816)
    - [Overlap](#overlap)
    - [GO enrichment](#go-enrichment)
    - [Check if mapped PC-genes enriched in DEGs (Warman
      2010)](#check-if-mapped-pc-genes-enriched-in-degs-warman-2010)
    - [Methylation difference at gene
      body](#methylation-difference-at-gene-body-1)
    - [Test for differential methylation at
      PC-genes](#test-for-differential-methylation-at-pc-genes)
    - [Import cgmaptools files](#import-cgmaptools-files-1)
  - [Intersect SC-vesicle 24-nt
    sRNAs](#intersect-sc-vesicle-24-nt-srnas)
  - [Metagene expression profile](#metagene-expression-profile)
    - [Metagene plots](#metagene-plots)
    - [plot_mfg.sh](#plot_mfgsh)
    - [Retrieve CGmap files](#retrieve-cgmap-files)
    - [55 MPGs](#55-mpgs)
    - [All genes](#all-genes)
    - [All TEs](#all-tes)
    - [All ShortStack clusters](#all-shortstack-clusters)
    - [All context on one plot](#all-context-on-one-plot)
- [Analysis 24-PHAS loci](#analysis-24-phas-loci)
  - [Get chr1-chr10 from B73 AGPv2](#get-chr1-chr10-from-b73-agpv2)
  - [Map 24-PHAS loci on B73 NAM5](#map-24-phas-loci-on-b73-nam5)
  - [Methylation at 24-PHAS loci](#methylation-at-24-phas-loci)
  - [Mapping sRNAs at 24-PHAS loci](#mapping-srnas-at-24-phas-loci)
    - [Sequence diversity sRNAs mapping
      MPGs](#sequence-diversity-srnas-mapping-mpgs-1)
    - [RPM sRNAs mapping MPGs](#rpm-srnas-mapping-mpgs-1)
    - [Proportion over all 24-nt
      sRNAs](#proportion-over-all-24-nt-srnas)
- [Analysis 21-PHAS loci](#analysis-21-phas-loci)
  - [Map 21-PHAS loci on B73 NAM5](#map-21-phas-loci-on-b73-nam5)
  - [Methylation at 21-PHAS loci](#methylation-at-21-phas-loci)
  - [Mapping sRNAs at 21-PHAS loci](#mapping-srnas-at-21-phas-loci)
  - [Sequence diversity sRNAs mapping
    MPGs](#sequence-diversity-srnas-mapping-mpgs-2)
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
- [Analysis Warman SC-pollen DEGs](#analysis-warman-sc-pollen-degs)
  - [Retrieve gene IDs](#retrieve-gene-ids)
  - [Mapping to DEGs](#mapping-to-degs)
  - [Sequence diversity sRNAs mapping
    MPGs](#sequence-diversity-srnas-mapping-mpgs-3)
    - [DEG downregulated in SCs](#deg-downregulated-in-scs)
    - [DEG upregulated in SCs](#deg-upregulated-in-scs)
  - [Abundance](#abundance-1)
    - [DEG downregulated in SCs](#deg-downregulated-in-scs-1)
    - [DEG upregulated in SCs](#deg-upregulated-in-scs-1)
  - [Which up DEGs drive the rRFs
    signal?](#which-up-degs-drive-the-rrfs-signal)
  - [Create methylation profiles](#create-methylation-profiles)
  - [Plot DEGs downregulated in SC](#plot-degs-downregulated-in-sc)
  - [Plot DEGs upregulated in SC](#plot-degs-upregulated-in-sc)
- [Subset Warman DEGs](#subset-warman-degs)
- [Focus on MPGs](#focus-on-mpgs)
- [Subset Warman DEGs](#subset-warman-degs-1)
- [Focus on genes heavily mapped by 24-nt
  sRNAs](#focus-on-genes-heavily-mapped-by-24-nt-srnas)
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
- [Permutation with probability weights
  pollen](#permutation-with-probability-weights-pollen)
  - [Matrix of probabilities](#matrix-of-probabilities)
  - [Permutation function](#permutation-function)
    - [All sRNAs](#all-srnas)
    - [MPGs 24-nt](#mpgs-24-nt)
    - [PC-genes 24-nt](#pc-genes-24-nt)
    - [24-PHAS](#24-phas)
    - [21-PHAS](#21-phas)
    - [24-nt TE](#24-nt-te)
    - [miRNAs](#mirnas)
- [Fisher’s exact test](#fishers-exact-test)
  - [All](#all)
  - [miRNAs](#mirnas-1)
  - [PC-genes 24-nt](#pc-genes-24-nt-1)
  - [MPG 24nt](#mpg-24nt)
  - [24-PHAS](#24-phas-1)
  - [21-PHAS](#21-phas-1)
  - [TE 24-nt](#te-24-nt)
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

cd /mnt/ceph-hdd/projects/scc_uanp_scholten/people/zicola/projects/pollen_vesicles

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
  freq_long <- melt(freq_df,
                    id.vars = "Position",
                    variable.name = "Nucleotide",
                    value.name = "Frequency")
  
  ggplot(freq_long, aes(x = Position, y = Frequency, fill = Nucleotide)) +
    geom_col() +
    scale_fill_manual(values = c(
      A = "#4daf4a",
      C = "#377eb8",
      G = "#ff7f00",
      T = "#e41a1c"
    )) +
    theme_minimal(base_size = 14) +
    labs(
      title = title,
      x = "Position",
      y = "Frequency"
    )
}

reorder_samples <- function(df){
    df$tissue <- factor(df$tissue, levels=c("pollen","SC","F5","F6","F7","F8","F9"), ordered=T)
    return(df)
}

# Source function for GO analysis
source("P:/git_repositories/GOMAP_maize_B73_NAM5/go_functions.R", chdir = T)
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

| SRR         | Sample           | Type        |
|-------------|------------------|-------------|
| SRR28009040 | F5_rep1_sRNA     | sRNA-seq    |
| SRR28009039 | F5_rep2_sRNA     | sRNA-seq    |
| SRR28009038 | F5_rep3_sRNA     | sRNA-seq    |
| SRR36219749 | F6_rep1_sRNA     | sRNA-seq    |
| SRR36219748 | F6_rep2_sRNA     | sRNA-seq    |
| SRR36219746 | F6_rep3_sRNA     | sRNA-seq    |
| SRR36219745 | F7_rep1_sRNA     | sRNA-seq    |
| SRR36219744 | F7_rep2_sRNA     | sRNA-seq    |
| SRR36219743 | F7_rep3_sRNA     | sRNA-seq    |
| SRR36219742 | F8_rep1_sRNA     | sRNA-seq    |
| SRR36219741 | F8_rep2_sRNA     | sRNA-seq    |
| SRR37071539 | F8_rep3_sRNA     | sRNA-seq    |
| SRR36219740 | F9_rep1_sRNA     | sRNA-seq    |
| SRR36219739 | F9_rep2_sRNA     | sRNA-seq    |
| SRR36219747 | F9_rep3_sRNA     | sRNA-seq    |
| SRR28009037 | pollen_rep1_sRNA | sRNA-seq    |
| SRR28009044 | pollen_rep2_sRNA | sRNA-seq    |
| SRR28009036 | SC_B73_1         | sRNA-seq    |
| SRR28009035 | SC_B73_2         | sRNA-seq    |
| SRR28009043 | SC_B73_3         | sRNA-seq    |
| SRR28009046 | 70SC_BS          | PBAT BS-seq |
| SRR28009046 | 70SC_BS          | PBAT BS-seq |
| SRR28009045 | 84SC_BS          | PBAT BS-seq |
| SRR28009045 | 84SC_BS          | PBAT BS-seq |
| SRR28009041 | 87SC_BS          | PBAT BS-seq |
| SRR28009041 | 87SC_BS          | PBAT BS-seq |
| SRR28009042 | pollen_degradome | Degradome   |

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

## Trimming

sRNA-seq libraries were made with the Small-seq protocol
(Hagemann-Jensen et al. 2018). The trimming includes an additional step
to remove the unique molecular identifiers (UMI).

``` bash
# Remove 3' adapter
cutadapt -a tggaattctcgggtgccaagg --discard-untrimmed <fastq.fq.gz> | \
  cutadapt -m 18 -o <fastq.trimmed.fq.gz> -

# Collapse reads with the same UMI
zcat <fastq.trimmed.fq.gz> | fastx_collapser -o <collapsed.fa>

# Remove UMI sequence
cutadapt -g ^NNNNNNNNCA --discard-untrimmed <collapsed.fa> | \
  cutadapt -m 18 -M 37 -o <collapsed.trimmed_UMI.fa> -
```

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

app_shortcut="apptainer run --bind /user/zicola/u14929/PROJECTS/pollen_vesicles/data /sw/container/bioinformatics/cutadapt-5.0.sif"

input_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p smallseq_samples.txt)
name_fastq=$(echo "$input_file" | cut -d. -f1)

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

## Mapping

We consider only sRNAs mapping without mismatch to the B73 NAM5 assembly
(chromosomes and scaffolds). Fasta file was obtained on
<https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.fa.gz>

``` bash

# Get B73 NAM5 genome (chromosomes and contigs)
wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0.fa.gz
gunzip Zm-B73-REFERENCE-NAM-5.0.fa.gz

# Index genome
module load gcc/14.2.0 bowtie/1.3.1 samtools/1.21
srun -p medium --cpus-per-task=4 --mem=16G --time=02:00:00 bowtie-build \
  -f Zm-B73-REFERENCE-NAM-5.0.fa bowtie_index/index_Zm_B73_NAM5 

# Map the reads without any mismatch allowed
bowtie -S -l 37 -n 0 -x index_Zm_B73_NAM5 --threads 8 -f <collapsed.fa> | \
  samtools sort | samtools view -F 4 -b -o <mapped_reads.bam> -
```

``` bash

#!/bin/bash
#SBATCH --job-name=bowtie2
#SBATCH --output=job-%x-%j.out
#SBATCH --error=job-%x-%j.err
#SBATCH --cpus-per-task=8
#SBATCH --mem=12G
#SBATCH --time=00:40:00
#SBATCH --partition=medium
#SBATCH --mail-type=END
#SBATCH --mail-user=johan.zicola@uni-goettingen.de
#SBATCH --array=1-21

module load gcc/14.2.0 samtools/1.21 bowtie/1.3.1

index="/user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5"

fasta_file=$(sed -n ${SLURM_ARRAY_TASK_ID}p list_files.txt)

bowtie -S -l 37 -n 0 -x $index --threads 8 -f $fasta_file | \
  samtools sort | samtools view -F 4 -b -o mapped/${fasta_file%%.*}.bam -

# Convert to fasta
samtools fasta -F 4 mapped/${fasta_file%%.*}.bam > mapped/fasta/${fasta_file%%.*}.fa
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

# Collapse fasta files
for i in *fa; do
  ~/bin/fastx_toolkit/fastx_collapser -i $i -o collapsed/${i%%.*}.fa &
done


# Format and sort data by sequence name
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

directory="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/trimmed_fastq/fasta/mapped/fasta/collapsed/formated/"

java -jar /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/scripts/GenerateDatasetJoinShellScript/dist/GenerateDatasetJoinShellScript.jar \
    -fileEnding txt -directory $directory

# Remove txt suffix that are added in header of the file
sed -i 's/\.txt//g' header.csv

bash merge_datasets.sh
```

``` bash

wc -l merged_dataset.csv
4116474 merged_dataset.csv

# I need to remove the name of the first column (sequence)
sed -i 's/sequence//' header.csv

# Put back underscores in header
sed -i 's/-/_/g' header.csv

# Add header
cat header.csv merged_dataset.csv > cts_with_header.txt

unix2dos cts_with_header.txt

cut -d' ' -f1 merged_dataset.csv > all_sRNAs_18_37nt.txt
```

We end up with a total of 4,116,474 sRNAs across all tissues.

Get all 4M sequences in a fasta file.

``` r
all_sRNAs_18_37nt <- read.table("data/all_sRNAs_18_37nt.txt", quote="\"", comment.char="")

make_fasta(vector_sequence = all_sRNAs_18_37nt$V1, path_output = "data/all_sRNAs_18_37nt.fa")
```

## PCA small RNA expression (Fig. 4A)

``` r
# Import the cts matrix (not gene name is now the row name => required)
cts <- read.table("data/cts_with_header.txt", header=TRUE, row.names=1, check.names = FALSE)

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

## Vesicle fractions only (Fig. 4B)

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
cts <- read.table("data/merged_dataset_with_header.csv", header=TRUE, row.names=1, check.names = FALSE)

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

saveRDS(df_RPM, "data/df_RPM.Rds")

# Turn into a long list

# Move to long list
df_RPM_long <- df_RPM %>% gather(sample, RPM, F5_rep1:pollen_rep3)

# sample as factor
df_RPM_long$sample <- as.factor(df_RPM_long$sample)

# Create a factor tissue
df_RPM_long$tissue <- sapply(str_split(df_RPM_long$sample, "_"), "[[", 1)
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
srun -p medium --time=00:40:00 bowtie -n 0 -S --threads 16 -x mapping_tRNA/zeaMay8_tRNAs -f all_sRNAs_18_37nt.fa  | \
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

list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

list_unique_sRNAs_clean <- lapply(list_unique_sRNAs, function(x) x[!x %in% list_rRF_tRF_sequences])

saveRDS(list_unique_sRNAs_clean, "data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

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
srun -p medium bowtie-build -f Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.exon.merged.concatenated.fa bowtie_index_exon_intron/exon

# Index introns
srun -p medium bowtie-build -f Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.intron.merged.concatenated.fa bowtie_index_exon_intron/intron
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
df_RPM_long_sum <- df_RPM_long_genes_annotated %>% filter(RPM>0) %>% group_by(size, tissue, category) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)
```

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
```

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

df_miRNA_unique <- df_miRNA_RPM_annotated_dup_removed %>% select(sequence) %>% unique()
# 33 miRNAs identified

make_fasta(vector_sequence = as.vector(df_miRNA_unique$sequence), path_output = "data/annotated_sRNAs/miRNA.fa")

df1 <- df_miRNA_RPM_annotated_dup_removed %>% group_by(miR_family, sample, tissue) %>% summarize(RPM_sum=sum(RPM), .groups='drop')

df2  <- df1 %>% group_by(miR_family, tissue) %>% 
  summarize(RPM_mean=sum(RPM_sum)/n(), nb_sequence=n(), sd=sd(RPM_sum), .groups='drop')

# Create family by splitting miRNA name
df_miRNA_RPM_annotated_high <- df_miRNA_RPM_annotated %>% filter(RPM>150)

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

33 unique sequences found. Export them in fasta for degradome analysis.

``` r
df_miRNA <- df_miRNA_RPM_annotated %>% dplyr::select(sequence, miR_family) %>% unique()

make_fasta(as.vector(unique(df_miRNA$sequence)), path_output = "data/miRNA_present.fa")
```

1.  

# Degradome analysis

## library structure

Degradome libraries made according to [Li et al.,
2018](https://doi.org/10.1186/s13007-019-0524-7).

![](images/library_structure.png)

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

app_shortcut="apptainer run --bind /user/zicola/u14929/PROJECTS/pollen_vesicles/data /sw/container/bioinformatics/cutadapt-5.0.sif"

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

Normal run to initiate the build of the degradome \_dd file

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

# If the sRNA X returns 4 aligments in GSTaR, Cleaveland order them by decreasing MFEratio (or increasing Allen's score) and assign a p-value to each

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

Analyze the 33 miRNAs identified in our data.

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/degradome/cleaveland_analysis

module load gcc/14.2.0 bowtie/1.3.1

srun --time=03:00:00 --mem=500M -p medium perl ~/bin/CleaveLand4/GSTAr_v1-0/GSTAr_v1.pl -t miRNA_present.fa Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.cdna.fa > GSTAR_output/miRNA_present.gstar.txt &

# Do on ASUS (because HPC misses perl libraries)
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

Zm00001eb113950  
Zm00001eb215560  
Zm00001eb071830  
Zm00001eb052070  
Zm00001eb430300  
Zm00001eb269150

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

1.  

## Data EM-seq Zeng 2024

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

SRR29434326 still has 11% methylated Cs, which is indicative of
uncomplete conversion or something weird happening in plastid. I can’t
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

## Check MPGs as DEGs in Warman’s data

``` r
DEG_sig_SC_vs_pollen_Warman <- read.delim("data/warman_data/DEG_sig_SC_vs_pollen_Warman.txt", sep=" ")

MPGs <- read.table("data/MPG_55_genes_Zeng_2024.txt")

DEG_sig_SC_vs_pollen_Warman_MPGs <-  DEG_sig_SC_vs_pollen_Warman %>% filter(geneID %in% MPGs$V1)

DEG_SC_vs_pollen_Warman <- read.delim("data/warman_data/DEG_SC_vs_pollen_Warman.txt", sep=" ")

DEG_SC_vs_pollen_Warman_MPGs <-  DEG_SC_vs_pollen_Warman %>% filter(geneID %in% MPGs$V1)
# Still only one found
```

Only one gene (Zm00001eb175350) is among DEGs but it is less expressed
in SC than in pollen. I looked into the matrix for the 54 other MPGs are
there almost no read count (neither pollen or SC).

``` r
MPGs <- read.table("data/MPG_55_genes_Zeng_2024.txt")

cts <- read.delim("data/warman_data/cts_warman.txt", row.names = 1)

sample <- c("SC_1","SC_2","SC_3","SC_4","pollen_1","pollen_2","pollen_3","pollen_4")
tissue <- c(rep("SC",4),rep("pollen",4))

coldata <- data.frame(sample,tissue)
col_names <- names(coldata)
coldata[,col_names] <- lapply(coldata[,col_names] , factor)

### Check that sample names match in both files
all(colnames(cts) %in% coldata$sample)

cts_MPGs <- cts[MPGs$V1,]

cts_MPGs[rowSums(cts_MPGs) > 10,] %>% kable()
```

        SC_1    SC_2    SC_3    SC_4    pollen_1    pollen_2    pollen_3    pollen_4
    Zm00001eb175350 859 774 1180    1891    17504   10747   14486   27932

Only Zm00001eb175350 has more than 10 reads across all 8 samples

## Check Zeng’s B73.all.csv

Use Zeng’s data in
<https://raw.githubusercontent.com/dawelab/Natural-methylation-epialleles-correlate-with-gene-expression-in-maize/main/Data/B73.all.csv>

Data come originally from Zeng 2023
(<https://academic.oup.com/genetics/article/225/2/iyad146/7240088>)

``` r
B73_all <- read.csv("data/zeng_data/B73.all.csv")

B73_all_MPGs <-  B73_all %>% dplyr::filter(gene %in% MPGs$V1)

plot(B73_all_MPGs$tassel ~ B73_all_MPGs$anther)
```

![](images/correlation_expression_MPGs_anther_vs_tassel_Zeng_2023.png)

High correlation between tassel and anther, as expected.

## Expression in Warman et al 2020

Get AGPv4 MPG geneID from Zeng supp Excel file, get DEG results from
Warman 2020 (Supp table 11)

``` r
list_MPGs_AGPv4 <- read.table("data/warman_data/list_MPGs_AGPv4.txt", quote="\"", comment.char="")
# Only 37 hits

DEG_warman_AGPv4 <- read.delim("data/warman_data/DEG_warman_AGPv4.txt")
DEG_warman_AGPv4_MPG <-  DEG_warman_AGPv4 %>% dplyr::filter(gene %in% list_MPGs_AGPv4$V1)

# Some genes have several entries because there are two comparisons: MP - MS and MP - SC
# MS: unicellular microspore
# MP: Mature pollen
# SC: Sperm cells

DEG_warman_AGPv4_MPG <-  DEG_warman_AGPv4 %>% dplyr::filter(gene %in% list_MPGs_AGPv4$V1) %>% dplyr::filter(sample_2 != "MS-genome")

# Now only one row per gene
# Check expression (sample_1 = MP, sample_2 = SC)
plot(DEG_warman_AGPv4_MPG$value_1~ DEG_warman_AGPv4_MPG$value_2, ylab="Mature pollen", xlab="SC")
table(DEG_warman_AGPv4_MPG$significant)
hist(as.numeric(DEG_warman_AGPv4_MPG$log2.fold_change.))
```

![](images/expression_MPG_pollen_vs_SC_Warman_2020.png)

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

df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

x <- df_RPM_long_MPGs %>% filter(size=="24") %>% dplyr::select(sequence) %>% unique()
x <- df_RPM_long_MPGs  %>% select(sequence) %>% unique()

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

list_vesicles <- list_unique_sRNAs_PC_genes_24nt[c(1,2,3,4,5)]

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

``` bash

# Retei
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

### GO enrichment

#### Intersect

``` r
intersect_geneID <- read.table("data/cgmaptools_data/PC_genes/intersect/merged.geneID", quote="\"", comment.char="")

list_ego_results <- ego_analysis(intersect_geneID$V1)

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)


df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="BP") %>%
  head(10) %>%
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
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="CC") %>%
  head(13) %>%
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

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="MF") %>%
  head(12) %>%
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

#### Unique intersect (33)

``` r
list_ego_results <- ego_analysis(unique_intersect_geneID)

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)


df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="BP") %>%
  head(7) %>%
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

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="MF") %>%
  head(8) %>%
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

#### Not intersect

``` r
list_ego_results <- ego_analysis(not_intersect_geneID$V1)

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)


df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="BP") %>%
  head(10) %>%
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

``` r
df_ego_analysis_significant %>% arrange(qvalue) %>% filter(ontology=="MF") %>%
  head(10) %>%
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

### Check if mapped PC-genes enriched in DEGs (Warman 2010)

``` r
DEG_sig_SC_vs_pollen_Warman <- read.delim("data/warman_data/DEG_sig_SC_vs_pollen_Warman.txt", sep=" ")

intersect_geneID <- read.table("data/cgmaptools_data/PC_genes/intersect/merged.geneID", quote="\"", comment.char="")

library(GeneOverlap)

print("Test intersect")

overlap <- newGeneOverlap(DEG_sig_SC_vs_pollen_Warman$geneID,intersect_geneID$V1, genome.size=44392)
testGeneOverlap(overlap)
```

    GeneOverlap object:
    listA size=1468
    listB size=4118
    Intersection size=146
    Overlapping p-value=0.2
    Jaccard Index=0.0

No, the overlap of Warman SC-pollen DEGs and 24-nt mapped sRNAs is not
significant.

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
    (Intercept)               -2.67270    0.03281  -81.47 1.36e-07 ***
    conditionSC_not_intersect -0.26416    0.04039   -6.54  0.00282 ** 
    ---
    Signif. codes:  0 ‘***’ 0.001 ‘**’ 0.01 ‘*’ 0.05 ‘.’ 0.1 ‘ ’ 1

    (Dispersion parameter for quasibinomial family taken to be 1416.901)

        Null deviance: 64669.5  on 5  degrees of freedom
    Residual deviance:  5627.9  on 4  degrees of freedom
    AIC: NA

    Number of Fisher Scoring iterations: 3

## Intersect SC-vesicle 24-nt sRNAs

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")
df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")
df_RPM_long_PC_genes <- readRDS("data/unitas/unitas_output_4M/df_RPM_long_PC_genes.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_PC_genes_24nt <- lapply(list_unique_sRNAs_24nt, function(x) x[x %in% df_RPM_long_PC_genes$sequence])

# Get rid of MPG-mapped sRNAs
list_unique_sRNAs_PC_genes_24nt_wo_MPGs <- lapply(list_unique_sRNAs_PC_genes_24nt, function(x) x[!x %in% df_RPM_long_MPGs$sequence])

list_unique_sRNAs_PC_genes_24nt <- list_unique_sRNAs_PC_genes_24nt_wo_MPGs

list_unique_sRNAs_PC_genes_24nt$pollen <- NULL

nb_sRNA_PC_genes_24nt <- length(unique(unlist(list_unique_sRNAs_PC_genes_24nt)))
# 91578
```

``` r
length(intersect(list_unique_sRNAs_PC_genes_24nt$SC,list_unique_sRNAs_PC_genes_24nt$F5))
length(intersect(list_unique_sRNAs_PC_genes_24nt$SC,list_unique_sRNAs_PC_genes_24nt$F6))
length(intersect(list_unique_sRNAs_PC_genes_24nt$SC,list_unique_sRNAs_PC_genes_24nt$F7))
length(intersect(list_unique_sRNAs_PC_genes_24nt$SC,list_unique_sRNAs_PC_genes_24nt$F8))
length(intersect(list_unique_sRNAs_PC_genes_24nt$SC,list_unique_sRNAs_PC_genes_24nt$F9))
```

``` r
library(GeneOverlap)

print("Test F5")

overlap <- newGeneOverlap(list_unique_sRNAs_PC_genes_24nt$F5,list_unique_sRNAs_PC_genes_24nt$SC, genome.size=nb_sRNA_PC_genes_24nt)
testGeneOverlap(overlap)

print("Test F6")

overlap <- newGeneOverlap(list_unique_sRNAs_PC_genes_24nt$F6,list_unique_sRNAs_PC_genes_24nt$SC, genome.size=nb_sRNA_PC_genes_24nt)
testGeneOverlap(overlap )

print("Test F7")

overlap <- newGeneOverlap(list_unique_sRNAs_PC_genes_24nt$F7,list_unique_sRNAs_PC_genes_24nt$SC, genome.size=nb_sRNA_PC_genes_24nt)
testGeneOverlap(overlap )

print("Test F8")

overlap <- newGeneOverlap(list_unique_sRNAs_PC_genes_24nt$F8,list_unique_sRNAs_PC_genes_24nt$SC, genome.size=nb_sRNA_PC_genes_24nt)
testGeneOverlap(overlap)

print("Test F9")

overlap <- newGeneOverlap(list_unique_sRNAs_PC_genes_24nt$F9,list_unique_sRNAs_PC_genes_24nt$SC, genome.size=nb_sRNA_PC_genes_24nt)
testGeneOverlap(overlap )
```

1.  

## Metagene expression profile

List of core genes (W22):
<https://github.com/dawelab/MethylatedPollenGenes/blob/main/Data/Zm-W22-REFERENCE-NRGENE-2.0_Zm00004b.1_Core_pollen.gff3>
from Hufford et al 2021 (10.1126/science.abg5289)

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

<https://www.nature.com/articles/s41467-024-52620-y#Sec16>

> Metagene methylation profiles were produced using the CGmapTools MFG
> tool v1.271. Methylation values for whole genes and promoters
> (upstream 600-bp) were obtained with the CGmapTools MTR tool. Genes or
> promoters lacking at least 30 informative CGs were removed from the
> analysis. Since the number of informative cytosines varied depending
> on the source methylome data, each of the five tissues retained
> different numbers of genes and promoters.

See more methods in
<https://academic.oup.com/plcell/article/34/10/3685/6625667?guestAccessKey=#374769956>

<https://cgmaptools.github.io/quick-start/>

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

### 55 MPGs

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

### All genes

``` bash

source activate cgmaptools

cut -f1,2,3,6 ~/genomes/B73_NAM5/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.genes.bed > genes.bed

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

### All TEs

### All ShortStack clusters

``` bash
source activate cgmaptools

module load bedops

# Convert gff3 to bed
gff3="/mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/shortstack/shortstack_pooled_replicates/Results.gff3"

gff2bed < $gff3 > shortstack_clusters.bed

cut -f1,2,3,6 shortstack_clusters.bed | grep "^chr" - > shortstack_clusters.cleaned.bed

cgmaptools bed2fragreg -i shortstack_clusters.cleaned.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o shortstack_clusters.frag.3kb.bed

frag_file="shortstack_clusters.frag.3kb.bed"
out_folder="shortstack_clusters"

for j in CG CHG CHH; do
  for i in CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

cd shortstack_clusters

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="shortstack_clusters"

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

### All context on one plot

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/wgbs/SC_rep2/bam_files


module load r

gunzip SC_rep2.CGmap.gz

for i in CG CHG CHH; do
  srun -p scc-cpu --time=01:00:00 cgmaptools mfg -i SC_rep2.CGmap -r MPGs_Zeng_2024.frag.3kb.bed -x $i > SC_rep2.${i}.mfg &
done

for i in CG CHG CHH; do
  grep -E "Region_ID|total_ave_mC" SC_rep2.${i}.mfg > SC_rep2.${i}.avg.mfg
  cgmaptools fragreg -i SC_rep2.${i}.avg.mfg -r 0.5 -o SC_rep2.${i}.avg.pdf -f pdf
done

# 
head -n1 SC_rep2.CG.avg.mfg > merged.mfg

for i in *avg.mfg; do
  tail -n 1 $i > tmp1
  name=$(echo "$i" | cut -d. -f1,2)
  sed -i "s/total_ave_mC/$name/" tmp1
  cat tmp1 >> merged.mfg
  rm tmp1
done

cgmaptools fragreg -i merged.mfg -r 0.5 -o merged.pdf -f pdf
```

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

### Sequence diversity sRNAs mapping MPGs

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
x <- df_RPM_long_PHAS %>% filter(size=="24") %>% dplyr::select(sequence) %>% unique()
# 7224 (7166 when tRFs and rRFs removed)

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
x <- df_RPM_long_PHAS %>% filter(size=="21") %>% dplyr::select(sequence) %>% unique()
# 1410 (1346 if rRF/tRFs removed)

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

# Analysis Warman SC-pollen DEGs

Retrieve

## Retrieve gene IDs

``` r
DEG_sig_SC_vs_pollen_Warman <- read.delim("data/DEG_sig_SC_vs_pollen_Warman.txt")

# Get genes upregulated in SC

DEG_SC_up <- DEG_sig_SC_vs_pollen_Warman %>% filter(log2FoldChange > 0)
DEG_SC_down <- DEG_sig_SC_vs_pollen_Warman %>% filter(log2FoldChange < 0)

# Verify if correct on cts
cts_Warman <- read.delim("data/cts_warman.txt", row.names = 1)
# Yes, it fits

# Export names of the genes in text file

write(DEG_SC_up$geneID, "data/warman_SC_up.txt")
write(DEG_SC_down$geneID, "data/warman_SC_down.txt")
```

1047 up and 723 down regulated genes in SC compared to pollen

``` bash

module load bedops

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs

wget https://download.maizegdb.org/Zm-B73-REFERENCE-NAM-5.0/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3

gff="/user/zicola/u14929/genomes/B73_NAM5/Zm-B73-REFERENCE-NAM-5.0_Zm00001eb.1.gff3"

# Recover coordinates of all genes

awk '$3=="gene"' $gff | gff2bed > genes.bed

cut -f10 genes.bed | cut -d'=' -f2 | cut -d';' -f1 > geneID

cut -f1,2,3,6 genes.bed | paste - geneID > genes1.bed

grep -w -f warman_SC_down.txt genes1.bed | cut -f1-5 | sort | uniq > warman_SC_down.bed
# 613/723 retrieved

grep -w -f warman_SC_up.txt genes1.bed | cut -f1-5 | sort | uniq > warman_SC_up.bed
# 902/1047
```

I could retrieve 613/723 downregulated DEGs (down SC, up pollen) and
902/1047 upregulated DEGs (up SC, down pollen)

## Mapping to DEGs

``` bash

module load gcc bedtools2 bowtie samtools

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_warman_DEGs

# Keep only name as 4th column to get name in the fasta
cut -f1,2,3,5 warman_SC_down.bed > warman_SC_down.name.bed
cut -f1,2,3,5 warman_SC_up.bed > warman_SC_up.name.bed

# Retrieve fasta and keep only geneID as fasta header
# SC down
bedtools getfasta -fi /user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa -bed warman_SC_down.name.bed -nameOnly > warman_SC_down.fa

# SC up
bedtools getfasta -fi /user/zicola/u14929/genomes/B73_NAM5/bowtie_index/index_Zm_B73_NAM5.fa -bed warman_SC_up.name.bed -nameOnly > warman_SC_up.fa

bowtie-build -f warman_SC_down.fa warman_SC_down

bowtie-build -f warman_SC_up.fa warman_SC_up

bowtie -S -l 37 -n 0 -x warman_SC_down --threads 8 -f ../all_sRNAs_18_37nt.fa | \
  samtools sort | samtools view -F 4 -b -o warman_SC_down.bam -

# reads processed: 4116474
# reads with at least one alignment: 197368 (4.79%)
# reads that failed to align: 3919106 (95.21%)

bowtie -S -l 37 -n 0 -x warman_SC_up --threads 8 -f ../all_sRNAs_18_37nt.fa | \
  samtools sort | samtools view -F 4 -b -o warman_SC_up.bam -

# reads processed: 4116474
# reads with at least one alignment: 243445 (5.91%)
# reads that failed to align: 3873029 (94.09%)


samtools view -b warman_SC_down.bam | samtools bam2fq | \
seqkit fq2fa - -o warman_SC_down_sRNA.fa

samtools view -b warman_SC_up.bam | samtools bam2fq | \
seqkit fq2fa - -o warman_SC_up_sRNA.fa
```

## Sequence diversity sRNAs mapping MPGs

### DEG downregulated in SCs

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_subset <- fasta_to_df("data/annotated_sRNAs/warman_SC_down_sRNA.fa")

df_RPM_long_subset <- df_RPM_long %>% filter(sequence %in% df_subset$sequence)

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_subset_cleaned <- df_RPM_long_subset %>% filter(!sequence %in% list_rRF_tRF_sequences)

saveRDS(df_RPM_long_subset_cleaned, "data/df_RPM_warman_SC_down_sRNA.Rds")

df_RPM_long_subset_cleaned <- readRDS("data/df_RPM_warman_SC_down_sRNA.Rds")

# Check non-overlapping sRNAs
df_RPM_long_sum <- df_RPM_long_subset_cleaned %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>%  
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping downregulated genes in SC") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### DEG upregulated in SCs

``` r
df_RPM_long <- readRDS("data/df_RPM_long.Rds")

df_subset <- fasta_to_df("data/annotated_sRNAs/warman_SC_up_sRNA.fa")

df_RPM_long_subset <- df_RPM_long %>% filter(sequence %in% df_subset$sequence)

# Remove sRNAs annotated as tRFs or rRFs
list_rRF_tRF_sequences <- readRDS("data/list_rRF_tRF_sequences.Rds")

df_RPM_long_subset_cleaned <- df_RPM_long_subset %>% filter(!sequence %in% list_rRF_tRF_sequences)

saveRDS(df_RPM_long_subset_cleaned, "data/df_RPM_warman_SC_up_sRNA.Rds")

df_RPM_long_subset_cleaned <- readRDS("data/df_RPM_warman_SC_up_sRNA.Rds")

# Check non-overlapping sRNAs
df_RPM_long_sum <- df_RPM_long_subset_cleaned %>% filter(RPM>0) %>% group_by(size, tissue) %>% 
  summarize(n_sum=n_distinct(sequence), .groups='drop')

col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

df_RPM_long_sum <- reorder_samples(df_RPM_long_sum)

df_RPM_long_sum %>%  
  ggplot(aes(x = size, y = n_sum, fill = tissue)) +
  geom_bar(stat = "identity", position=position_dodge()) +
  scale_fill_manual(values=col) +
  theme_bw() +
  ggtitle("Number of sRNAs mapping upregulated genes in SC") +
  ylab("Number of sequences") +
  xlab("Size in nt") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

## Abundance

### DEG downregulated in SCs

``` r
df_RPM_long_subset <- readRDS("data/df_RPM_warman_SC_down_sRNA.Rds")

long_df_rpm_size <- df_RPM_long_subset %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")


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
  ggtitle("Expression of sRNAs mapping downregulated genes in SC") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

``` r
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
  ggtitle("Expression of sRNAs mapping downregulated genes in SC") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

### DEG upregulated in SCs

``` r
df_RPM_long_subset <- readRDS("data/df_RPM_warman_SC_up_sRNA.Rds")

long_df_rpm_size <- df_RPM_long_subset %>% group_by(size, sample, tissue) %>% 
  summarize(RPM=sum(RPM), .groups='drop') %>% 
  arrange(RPM)

long_df_rpm_size_mean <- long_df_rpm_size %>% group_by(size, tissue) %>% 
  summarize(RPM_mean=sum(RPM)/n(), sd=sd(RPM), .groups='drop')

long_df_rpm_size_mean <- reorder_samples(long_df_rpm_size_mean)


col <- c("#8c2d04","#fec44f", "#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")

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
  ggtitle("Expression of sRNAs mapping upregulated genes in SC") +
  theme(axis.text.x = element_text(color = "black"), 
        axis.text.y = element_text(color = "black"), 
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5)) + 
  scale_y_continuous(labels = scales::comma_format())
```

## Which up DEGs drive the rRFs signal?

Maybe only one or few genes are mapping rRFs.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_warman_DEGs

# Genes with highest read count mapping
samtools view warman_SC_up.bam | cut -f3 | sort | uniq -c | sort | tail
   3248 Zm00001eb220060
   3547 Zm00001eb093260
   3640 Zm00001eb204990
   3869 Zm00001eb090590
   3934 Zm00001eb179140
   4693 Zm00001eb438470
   5096 Zm00001eb185500
   5292 Zm00001eb014020
   7099 Zm00001eb003150
 112507 Zm00001eb334630

# genes with most sRNAs is 751,401 bp long!
# Second one is only 4,783 bp (Zm00001eb003150)

samtools view warman_SC_up.bam | grep "Zm00001eb334630" | cut -f6 | sort | uniq -c
   3617 18M
   4668 19M
   6120 20M
  12579 21M
  26823 22M
  18290 23M
  34314 24M
   2214 25M
    646 26M
    413 27M
    396 28M
    375 29M
    346 30M
    324 31M
    265 32M
    273 33M
    231 34M
    216 35M
    200 36M
    197 37M

samtools view warman_SC_up.bam | grep "Zm00001eb003150" | cut -f6 | sort | uniq -c
    310 18M
    304 19M
    322 20M
    370 21M
    351 22M
    370 23M
    405 24M
    395 25M
    415 26M
    392 27M
    389 28M
    383 29M
    361 30M
    326 31M
    370 32M
    353 33M
    325 34M
    322 35M
    323 36M
    313 37M

# Equidistribution, indication of degradation


bowtie -S -l 37 -n 0 -x warman_SC_up --threads 8 -f ../unitas_output_4M/fasta/unitas.rRNA.fas | \
  samtools sort | samtools view -F 4 -b -o rRNA_warman_SC_up.bam 
  
# reads processed: 253572
# reads with at least one alignment: 11188 (4.41%)
# reads that failed to align: 242384 (95.59%)


# How many genes mapped
samtools view rRNA_warman_SC_up.bam | cut -f3 | sort | uniq  | wc -l
33

samtools view rRNA_warman_SC_up.bam | cut -f3 | sort | uniq   > rRNA_warman_SC_up_mapped_genes.txt

samtools view rRNA_warman_SC_up.bam | cut -f3 | sort | uniq -c | sort -r | head
   5037 Zm00001eb334630
   4389 Zm00001eb438470
   1116 Zm00001eb262460
    161 Zm00001eb257070
    123 Zm00001eb392570
    107 Zm00001eb139130
     96 Zm00001eb185500
     34 Zm00001eb204990
     23 Zm00001eb179140
     18 Zm00001eb036940

samtools view warman_SC_up.bam | grep "Zm00001eb334630" | cut -f6 | sort | uniq -c
 3617 18M
   4668 19M
   6120 20M
  12579 21M
  26823 22M
  18290 23M
  34314 24M
   2214 25M
    646 26M
    413 27M
    396 28M
    375 29M
    346 30M
    324 31M
    265 32M
    273 33M
    231 34M
    216 35M
    200 36M
    197 37M


grep Zm00001eb262460 genes.bed
chr6    17647651        17647894        .       .       +       NAM     gene    .       ID=Zm00001eb262460;biotype=protein_coding;logic_name=cshl_gene;UNIPROT_ID=A0A804PRH3;UNIPROT_NAME=Uncharacterized protein;display_name=Zm00001eb262460;canonical_transcript=Zm00001eb262460_T001


grep "Zm00001eb438470" genes.bed
scaf_181        6779    7332    .       .       +       NAM     gene    .       ID=Zm00001eb438470;biotype=protein_coding;logic_name=cshl_gene;UNIPROT_ID=A0A804RUL0;UNIPROT_NAME=Uncharacterized protein;display_name=Zm00001eb438470;canonical_transcript=Zm00001eb438470_T001

grep "Zm00001eb334630" genes.bed
chr8    9316122 10067523        .       .       -       NAM     gene    .       ID=Zm00001eb334630;biotype=protein_coding;logic_name=cshl_gene;Alias=Zm00001e025667;UNIPROT_ID=A0A804QHQ4%3B A0A804QI70%3B A0A804QI90%3B A0A804QJS0%3B A0A804QJS7%3B A0A804QJT7%3B A0A804QK37%3B A0A804QK48%3B A0A804QKZ3%3B A0A804QLQ0%3B A0A804UFH2%3B B4FE27%3B A0A1D6FD31%3B A0A1D6FD40%3B A0A1D6FD72%3B A0A1D6FD73%3B A0A804QGX2%3B A0A804QHP2%3B A0A804QJT0%3B K7UTK8%3B K7VPE7%3B K7VPG6;UNIPROT_NAME=Protein kinase domain-containing protein%3B Cysteine-rich receptor-like protein kinase 37%3B Receptor-like kinase4%3B Wall-associated receptor kinase galacturonan-binding domain-containing protein;GO_ID=GO:0006468,GO:0004672,GO:0030247,GO:0016020,GO:0004674,GO:0005524;GO_NAME=protein phosphorylation, protein kinase activity, polysaccharide binding, membrane, protein serine/threonine kinase activity, ATP binding;display_name=Zm00001eb334630;canonical_transcript=Zm00001eb334630_T012

 grep Zm00001eb262460 genes.bed
chr6    17647651        17647894        .       .       +       NAM     gene    .       ID=Zm00001eb262460;biotype=protein_coding;logic_name=cshl_gene;UNIPROT_ID=A0A804PRH3;UNIPROT_NAME=Uncharacterized protein;display_name=Zm00001eb262460;canonical_transcript=Zm00001eb262460_T001



# Genes mapped by 19-nt rRFs

samtools view rRNA_warman_SC_up.bam | awk '$6=="19M"' | cut -f3 | sort | uniq -c | sort -r
    286 Zm00001eb334630
    240 Zm00001eb438470
     66 Zm00001eb262460
     14 Zm00001eb257070
      7 Zm00001eb392570
      5 Zm00001eb139130
      4 Zm00001eb185500
      2 Zm00001eb204990
      1 Zm00001eb317200
      1 Zm00001eb220060
      1 Zm00001eb128000
      1 Zm00001eb090590
      1 Zm00001eb036940


samtools view rRNA_warman_SC_up.bam | awk '$6=="28M"' | cut -f3 | sort | uniq -c | sort -r
    229 Zm00001eb438470
     51 Zm00001eb262460
     25 Zm00001eb334630
      1 Zm00001eb317200
      1 Zm00001eb179140
      1 Zm00001eb036940
      
grep Zm00001eb438470 genes.bed
scaf_181        6779    7332    .       .       +       NAM     gene    .       ID=Zm00001eb438470;biotype=protein_coding;logic_name=cshl_gene;UNIPROT_ID=A0A804RUL0;UNIPROT_NAME=Uncharacterized protein;display_name=Zm00001eb438470;canonical_transcript=Zm00001eb438470_T001

chr6    17647651        17647894        .       .       +       NAM     gene    .       ID=Zm00001eb262460;biotype=protein_coding;logic_name=cshl_gene;UNIPROT_ID=A0A804PRH3;UNIPROT_NAME=Uncharacterized protein;display_name=Zm00001eb262460;canonical_transcript=Zm00001eb262460_T001
# This one falls with 25S
```

Check how many DEGs overlap with the NORs

``` bash

echo -e "chr6\t16459135\t24391599" > NOR.bed

bedtools intersect -a warman_SC_down.bed -b NOR.bed
chr6    18142030        18146310        -       Zm00001eb262530
chr6    19295923        19297544        -       Zm00001eb262760

bedtools intersect -a warman_SC_up.bed -b NOR.bed -nonamecheck
chr6    17647651        17647894        +       Zm00001eb262460
```

33 genes are mapping rRFs

``` r
gene_ID <- c("Zm00001eb003150","Zm00001eb036940","Zm00001eb066580","Zm00001eb075500","Zm00001eb090590","Zm00001eb103490","Zm00001eb118900","Zm00001eb124790","Zm00001eb128000","Zm00001eb139130","Zm00001eb144320","Zm00001eb152020","Zm00001eb179140","Zm00001eb185500","Zm00001eb204990","Zm00001eb205270","Zm00001eb210530","Zm00001eb220060","Zm00001eb232020","Zm00001eb253620","Zm00001eb257070","Zm00001eb262460","Zm00001eb269400","Zm00001eb305980","Zm00001eb317200","Zm00001eb334630","Zm00001eb374580","Zm00001eb376070","Zm00001eb376990","Zm00001eb392570","Zm00001eb417700","Zm00001eb421380","Zm00001eb438470")

list_ego_results <- ego_analysis(gene_ID)

lapply(list_ego_results, function(x) sum(x@result$p.adjust < 0.05))

# Turn list of enrichResult objects into one dataframe
df_ego_analysis <- enrichResult2dataframe(list_ego_results)

# Keep only significant hits (here I use alpha risk 5%)
df_ego_analysis_significant <- df_ego_analysis %>% dplyr::filter(p.adjust < 0.05)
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

## Create methylation profiles

``` bash

cgmaptools bed2fragreg -i warman_SC_up.cleaned.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o warman_SC_up.frag.3kb.bed

cgmaptools bed2fragreg -i warman_SC_down.cleaned.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o warman_SC_down.frag.3kb.bed

mkdir warman_SC_down

frag_file="warman_SC_down.frag.3kb.bed"
out_folder="warman_SC_down"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done

mkdir warman_SC_up

frag_file="warman_SC_up.frag.3kb.bed"
out_folder="warman_SC_up"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done
```

## Plot DEGs downregulated in SC

``` bash

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="warman_SC_down"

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

## Plot DEGs upregulated in SC

``` bash

\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="warman_SC_up"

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

# Subset Warman DEGs

Look for DEGs that are DEGs but barely expressed in SC.

``` r
# Verify if correct on cts
cts_Warman <- read.delim("data/warman_data/cts_warman.txt", row.names = 1)

coldata <- data.frame(
  sample = c("SC_1", "SC_2", "SC_3", "SC_4", "pollen_1", "pollen_2", "pollen_3", "pollen_4"),
  tissue = c("SC", "SC", "SC", "SC", "pollen", "pollen", "pollen", "pollen")
, stringsAsFactors = TRUE)

### Check that sample names match in both files
all(colnames(cts_Warman) == coldata$sample)
```

``` r
# Create a DESeqDataSet object
dds <- DESeqDataSetFromMatrix(countData = cts_Warman,
                              colData = coldata,
                              design= ~tissue)

# Variance stabilizing transformation
vsd <- vst(dds, blind=FALSE)

# Create PCA
pcaData <- plotPCA(vsd, intgroup=c("sample", "tissue"), returnData=TRUE)

# Get percentage variation
percentVar <- round(100 * attr(pcaData, "percentVar"))


col <- c("#8c2d04","#fec44f")

p <- ggplot(pcaData, aes(PC1, PC2, color=tissue, label=sample)) +  
  xlab(paste0("PC1: ",percentVar[1],"% variance")) + 
  ylab(paste0("PC2: ",percentVar[2],"% variance")) +  
  theme_bw() +  
  scale_color_manual(values=col) + 
  ggtitle("PCA sRNA expression") + 
  theme(axis.text.x = element_text(color="black"),
        axis.text.y = element_text(color="black"),
        axis.ticks = element_line(color = "black")) + 
  theme(plot.title = element_text(hjust = 0.5))

p + geom_text(size = 3)
```

``` r
keep <- rowSums(counts(dds)) >= 10
dds <- dds[keep, ]

## Generate expression model
# Get the read count and perform 3 steps: estimation of size factors, estimation of dispersion
# and negative binomial GLM fitting and Wald Statistics
dds <- DESeq(dds)

# Create a DESeqResults object
res <- results(dds)

sum(res$padj < 0.05, na.rm = TRUE)
# 1468 DEGs

DEG <- as.data.frame(res) %>% rownames_to_column("geneID")

write.table(DEG, "data/warman_data/DEG_SC_vs_pollen_Warman.txt", row.names = F, quote = F)

sigDEG <- as.data.frame(res) %>%
  rownames_to_column("geneID") %>%
  filter(padj < 0.05)

write.table(sigDEG, "data/warman_data/DEG_sig_SC_vs_pollen_Warman.txt", row.names = F, quote = F)
```

``` r
DEG_sig_SC_vs_pollen_Warman <- read.delim("data/warman_data/DEG_sig_SC_vs_pollen_Warman.txt", sep = " ")
# 1468
# Get genes upregulated in SC

# Check overlap DEGs from the two analyses

length(intersect(sigDEG$geneID, DEG_sig_SC_vs_pollen_Warman$geneID))
# 1366/1468 are shared
```

``` r
library(EnhancedVolcano)

EnhancedVolcano(res,
  lab = rownames(res),
  x = "log2FoldChange",
  y = "padj",
  axisLabSize = 12,
  xlab = bquote(~ Log[2] ~ Fold ~ Change),
  ylab = bquote(~ -Log[10] ~ P ~ Value),
  pCutoff = 0.05,
  FCcutoff = 2,
  col = c("#a6cee3", "#1f78b4", "#b2df8a", "#33a02c"),
  labSize = 4,
  title = "",
  subtitle = "DEGs SC vs pollen (Warman)",
  legendPosition = "bottom",
  legendLabSize = 10,
  legendIconSize = 4.0,
  drawConnectors = TRUE,
  widthConnectors = 0.75
)
```

Sort from the DEGs by expression levels in SC and take the top 100

``` r
cts_Warman <- read.delim("data/cts_warman.txt", row.names = 1)


average_SC <- rowMeans(cts_Warman[,1:4])
average_pollen <- rowMeans(cts_Warman[,5:8])

cts_average <- data.frame(
  geneID = rownames(cts_Warman),
  average_SC = average_SC,
  average_pollen = average_pollen,
  stringsAsFactors = TRUE)

cts_average_sig <- cts_average %>% filter(geneID %in% sigDEG$geneID)

cts_average_sig$diff <- cts_average_sig$average_pollen - cts_average_sig$average_SC

# Sort by increasing SC expression and take top 100 genes (out of 1468)

top100_down_SC <- cts_average_sig %>% arrange(average_SC) %>% select(geneID) %>% head(100)

write(as.character(top100_down_SC$geneID), "data/warman_SC_down_top100_low_SC.txt")
```

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs

dos2unix warman_SC_down_top100_low_SC.txt


grep -w -f warman_SC_down_top100_low_SC.txt genes1.bed | cut -f1-5 | sort | uniq > warman_SC_down_top100_low_SC.bed

cut -f1-4 warman_SC_down_top100_low_SC.bed > warman_SC_down_top100_low_SC.clean.bed

cgmaptools bed2fragreg -i warman_SC_down_top100_low_SC.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o warman_SC_down_top100_low_SC.frag.3kb.bed
```

``` bash
mkdir warman_SC_down

frag_file="warman_SC_down_top100_low_SC.frag.3kb.bed"
out_folder="warman_SC_down_top100_low_SC"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done
```

``` r
\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="warman_SC_down_top100_low_SC"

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

# Focus on MPGs

# Subset Warman DEGs

Look for DEGs that are DEGs but barely expressed in SC.

``` r
# Verify if correct on cts
cts_Warman <- read.delim("data/warman_data/cts_warman.txt", row.names = 1)

coldata <- data.frame(
  sample = c("SC_1", "SC_2", "SC_3", "SC_4", "pollen_1", "pollen_2", "pollen_3", "pollen_4"),
  tissue = c("SC", "SC", "SC", "SC", "pollen", "pollen", "pollen", "pollen")
, stringsAsFactors = TRUE)

### Check that sample names match in both files
all(colnames(cts_Warman) == coldata$sample)

# Keep only MPGs
MPGs <- read.table("data/MPG_55_genes_Zeng_2024.txt")

cts_MPGs <- cts_Warman[MPGs$V1,]

cts_MPGs
```

Looking at the Matrix, only one MPG seems expressed in SC/pollen:
Zm00001eb175350 with stronger expression in pollen. All other 54 genes
show either 0 read count or values below 7.

# Focus on genes heavily mapped by 24-nt sRNAs

I need to extract gene coordinates and correct by size. Then take the
top tier and check methylation.

``` bash

module load gcc samtools

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_warman_DEGs

# Get all genes mapped by 24-nt sRNAs

samtools view warman_SC_down.bam | grep "24M" > warman_SC_down.mapped.24nt.sam

wc -l warman_SC_down.mapped.24nt.sam
34333 warman_SC_down.mapped.24nt.sam

cut -f3 warman_SC_down.mapped.24nt.sam | sort | uniq | wc -l
461

# Get gene ID and number of sRNAs mapping

cut -f3 warman_SC_down.mapped.24nt.sam | sort | uniq -c | sort | awk '{print $2, $1}' > warman_SC_down.mapped.24nt.txt
```

461/613 down DEGs have 24-nt sRNAs mapped.

``` bash
# Get gene size
cd /user/zicola/u14929/genomes/B73_NAM5

awk '{print $3-$2}' gene.clean.bed > size_genes

paste gene.clean.bed size_genes > gene.clean.length.bed
```

Put the two files in R and merge results

``` r
gene_B73 <- read.delim("data/gene.clean.length.bed", header=FALSE)
colnames(gene_B73) <- c("chr","start","end","geneID","length")

warman_SC_down <- read.table("data/warman_SC_down.mapped.24nt.txt", quote="\"", comment.char="")
colnames(warman_SC_down) <- c("geneID","n_24nt")

warman_SC_down_merged <- merge.data.frame(gene_B73, warman_SC_down, by="geneID")

# Normalize sRNA count by size of the gene
warman_SC_down_merged$n_24nt_norm <- warman_SC_down_merged$n_24nt/warman_SC_down_merged$length

# Take top 100
top100_down_DEGs <- warman_SC_down_merged %>% arrange(desc(n_24nt_norm)) %>% head(100) %>% select(geneID)

# Export list gene
write(as.character(top100_down_DEGs$geneID), "data/warman_SC_down_top100_mapping_24nt.txt")
```

``` bash

cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/summary_CGmap_files/warman_DEGs

dos2unix warman_SC_down_top100_mapping_24nt.txt

grep -w -f warman_SC_down_top100_mapping_24nt.txt genes1.bed | cut -f1-5 | sort | uniq > warman_SC_down_top100_mapping_24nt.bed

cut -f1-4 warman_SC_down_top100_mapping_24nt.bed > warman_SC_down_top100_mapping_24nt.clean.bed

source activate cgmaptools

cgmaptools bed2fragreg -i warman_SC_down_top100_mapping_24nt.clean.bed -n 30 -F 500,500,500,500,500,500 -T 500,500,500,500,500,500 -o warman_SC_down_top100_mapping_24nt.frag.3kb.bed
```

``` bash
mkdir warman_SC_down_top100_mapping_24nt

frag_file="warman_SC_down_top100_mapping_24nt.frag.3kb.bed"
out_folder="warman_SC_down_top100_mapping_24nt"

for j in CG CHG CHH; do
  for i in ../CGmap_files/*CGmap; do
    name=$(basename $i | cut -d. -f1)
      srun --partition=scc-cpu --mem=8G --time=02:00:00 cgmaptools mfg -i $i -r $frag_file -c 1 -x $j > ${out_folder}/$name.$j.mfg &
  done
done
```

``` r
\ls -1 *mfg | cut -d. -f1 | sort | uniq > list_samples.txt

# Name region
frag_file="warman_SC_down_top100_mapping_24nt"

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

1.  

# TE analysis

## Mapping

Use the maizeTE02052020 fasta file used in UNITAS.

``` bash
cd /mnt/ceph-hdd/workspaces/ws/scc_uanp_scholten/u14929-pollen_project/pollen_vesicles/data/sRNA/mapping_TEs

module load gcc bowtie samtools

# Download B73 NAM5 TE annotation
wget https://raw.githubusercontent.com/oushujun/MTEC/master/maizeTE02052020

# I just need to add the prefix "TE|" so that Unitas 
# classifies the mapped sRNAs in the TE category
seqkit replace -p ^ -r "TE|" maizeTE02052020 > maizeTE02052020_renamed.fa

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

# Permutation with probability weights pollen

## Matrix of probabilities

To account for abundance, use read count for each sRNAs for sampling

``` r
cts <- readRDS("data/cts.Rds")
# 4116474

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_all <- unique((unlist(list_unique_sRNAs)))

# Filter out rRFs/tRFs (276,355)
ids <- rownames(cts) %in% list_unique_sRNAs_all

cts_sub <- cts[ids,]
# 3840119

# Sum read count across replicates
F5 <- rowSums(cts_sub[, 1:3])
F6 <- rowSums(cts_sub[, 4:6])
F7 <- rowSums(cts_sub[, 7:9])
F8 <- rowSums(cts_sub[, 10:12])
F9 <- rowSums(cts_sub[, 13:15])
SC <- rowSums(cts_sub[, 16:18])
pollen <- rowSums(cts_sub[, 19:21])

read_count <- c(F5,F6,F7,F8,F9,SC,pollen)

result_matrix <- matrix(read_count, nrow = dim(cts_sub)[1], ncol = 7)

# Probability by dividing each value by the sum of the column
prob_sRNA <- sweep(result_matrix, 2, colSums(result_matrix),`/`)

# Check, every column should sum to 1
colSums(prob_sRNA)
# OK

# Turn into dataframe
df_prob_sRNA <- as.data.frame(prob_sRNA)

# Add colnames
colnames(df_prob_sRNA) <- c("F5","F6","F7","F8","F9","SC","pollen")

# Add sequences as rownames
rownames(df_prob_sRNA) <- rownames(cts_sub)

saveRDS(df_prob_sRNA, "data/df_prob_sRNA_wo_tRF_rRFs.Rds")

df_prob_sRNA <- readRDS("data/df_prob_sRNA_wo_tRF_rRFs.Rds")
# 3840119 sequences

# Restrict to only sRNAs found in pollen

df_prob_sRNA_pollen <- df_prob_sRNA[df_prob_sRNA$pollen>0,]
# 1624432 sequences

saveRDS(df_prob_sRNA_pollen, "data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")
```

## Permutation function

``` r
permutation_SC <- function(df_input, tissue, nperm){
  
  df <- as.data.frame(matrix(nrow=nperm+1, ncol=2))
  colnames(df) <- c("value","tissue")
  df$tissue <- rep(tissue, nperm+1)
  df$tissue <- as.factor(df$tissue)
  
  nb_sRNA_tissue <- sum(df_input[[tissue]]>0)
  nb_sRNA_SC <- sum(df_input[["SC"]]>0)
  
  for (i in 1:nperm){
      subsample_sample <-  sample(rownames(df_input), size = nb_sRNA_tissue, 
                           replace = TRUE, prob = df_input[["pollen"]])
      subsample_SC <-  sample(rownames(df_input), size = nb_sRNA_SC, 
                     replace = TRUE, prob = df_input[["pollen"]])
      df$value[[i]] <- length(intersect(subsample_SC, subsample_sample))
  }
  
  # Add real value
  list_SC <- rownames(df_input[df_input[["SC"]]>0,])
  list_tissue <- rownames(df_input[df_input[[tissue]]>0,])
  df$value[[nperm+1]]  <- length(intersect(list_tissue, list_SC))
  
  return(df)
}

plot_permutation <- function(df_prob, nperm=100, title="Intersect sRNA with SC"){
  
  summary <- list()
  
  for (i in c("pollen","F5","F6","F7","F8","F9")){
    summary[[i]] <- permutation_SC(df_prob, i, nperm)
  }
  
  summary_bind <- do.call(rbind, summary)
  
  colnames(summary_bind) <- c("nb_intersect","tissue")
  summary_bind$tissue <- factor(summary_bind$tissue, levels=c("pollen","F5","F6","F7","F8","F9"), ordered=T)
  
  col <- c("#8c2d04","#7fcdbb","#41b6c4","#1d91c0","#225ea8","#0c2c84")
  
  p1 <- ggboxplot(summary_bind, x = "tissue", y = "nb_intersect", fill = "tissue", palette = col, outliers = F) + 
    geom_jitter(aes(color = tissue), width = 0.2, height = 0, alpha = 0.2) + 
    ggtitle(title) +
    ylab("sRNAs in intersect") +
    theme(
      axis.text.x = element_text(color = "black"),
      axis.text.y = element_text(color = "black"),
      axis.ticks = element_line(color = "black")
    ) +
    theme(plot.title = element_text(hjust = 0.5))
   
  return(p1)
}
```

### All sRNAs

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

plot_permutation(df_prob_sRNA, nperm=100)
```

![](images/permutation_all.png)

### MPGs 24-nt

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

list_MPGs_24nt <- df_RPM_long_MPGs %>% filter(size=="24") %>% pull(sequence) %>% unique() %>% as.character()

df_prob_sRNA_MPG <- na.omit(df_prob_sRNA[list_MPGs_24nt,])

plot_permutation(df_prob_sRNA_MPG, nperm=100, title="24-nt sRNAs mapping MPGs") 
```

![](images/24_nt_MPGs.png)

### PC-genes 24-nt

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")
df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")
df_RPM_long_PC_genes <- readRDS("data/unitas/unitas_output_4M/df_RPM_long_PC_genes.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_PC_genes_24nt <- lapply(list_unique_sRNAs_24nt, function(x) x[x %in% df_RPM_long_PC_genes$sequence])

# Get rid of MPG-mapped sRNAs
list_unique_sRNAs_PC_genes_24nt_wo_MPGs <- lapply(list_unique_sRNAs_PC_genes_24nt, function(x) x[!x %in% df_RPM_long_MPGs$sequence])

sRNA_PC_genes_24nt <- unique(unlist(list_unique_sRNAs_PC_genes_24nt_wo_MPGs))
sRNA_PC_genes_24nt_sub <- sRNA_PC_genes_24nt[sRNA_PC_genes_24nt %in% rownames(df_prob_sRNA)]

df_prob_sRNA_PC <- df_prob_sRNA[sRNA_PC_genes_24nt_sub,]

plot_permutation(df_prob_sRNA_PC, nperm=100, title="24-nt sRNAs mapping at PC-genes")
```

![](images/24_nt_PC_genes.png)

### 24-PHAS

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs, function(x) x[x %in% df_RPM_long_PHAS$sequence])

list_unique_sRNAs_PHAS <- unique(unlist(list_unique_sRNAs_PHAS))

sRNA_sub <- list_unique_sRNAs_PHAS[list_unique_sRNAs_PHAS %in% rownames(df_prob_sRNA)]

df_prob <- df_prob_sRNA[sRNA_sub,]

plot_permutation(df_prob, nperm=100, "sRNAs mapping at 24-PHAS loci")
```

![](images/sRNA_24_PHAS.png)

### 21-PHAS

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

nb_unique_sRNAs <- length(unique((unlist(list_unique_sRNAs))))

list_unique_sRNAs_PHAS <- lapply(list_unique_sRNAs, function(x) x[x %in% df_RPM_long_PHAS$sequence])

list_unique_sRNAs_PHAS <- unique(unlist(list_unique_sRNAs_PHAS))

sRNA_sub <- list_unique_sRNAs_PHAS[list_unique_sRNAs_PHAS %in% rownames(df_prob_sRNA)]

df_prob <- df_prob_sRNA[sRNA_sub,]

plot_permutation(df_prob, nperm=100, "sRNAs mapping at 21-PHAS loci")
```

![](images/sRNA_21_PHAS.png)

Not so clear where is the observed values. Look at the data

``` r
nperm=100

summary <- list()

for (i in c("pollen","F5","F6","F7","F8","F9")){
  summary[[i]] <- permutation_SC(df_prob, i, nperm)
}


for (i in c("pollen","F5","F6","F7","F8","F9")){
 print(summary[[i]]$value[[101]] == max(summary[[i]]$value))
}
```

    [1] TRUE
    [1] TRUE
    [1] TRUE
    [1] TRUE
    [1] TRUE
    [1] TRUE

For all permutations, the observed value is the highest.

### 24-nt TE

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_wo_rRFs_tRFs.Rds")

list_unique_sRNAs_24nt <- lapply(list_unique_sRNAs, function(x) x[nchar(x)=="24"])

list_unique_sRNAs_TEs <- lapply(list_unique_sRNAs_24nt, function(x) x[x %in% df_RPM_long_TEs$sequence])

list_unique_sRNAs_TEs <- unique(unlist(list_unique_sRNAs_TEs))

sRNA_sub <- list_unique_sRNAs_TEs[list_unique_sRNAs_TEs %in% rownames(df_prob_sRNA)]

df_prob <- df_prob_sRNA[sRNA_sub,]

plot_permutation(df_prob, nperm=100, "24-nt sRNAs mapping at TEs")
```

![](images/24_nt_TEs.png)

### miRNAs

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")

df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")

df_miRNA$size <- nchar(df_miRNA$sequence)

df_miRNA$miR_family <- sub(".*(miR[0-9]+)[a-z]?.*", "\\1", df_miRNA$id)

seq_filter <- unique(df_miRNA$sequence[df_miRNA$sequence %in% rownames(df_prob_sRNA)])

df_prob_sRNA_miRNA <- df_prob_sRNA[seq_filter,]

df_miRNA_simple <- df_miRNA %>% select(sequence, miR_family) %>% unique()

df_prob_sRNA_miRNA_annotated <-  merge(df_prob_sRNA, df_miRNA_simple, by.x=0, by.y="sequence")

plot_permutation(df_prob_sRNA_miRNA_annotated, nperm=100, "miRNAs")
```

![](images/miRNAs_permutation.png)

# Fisher’s exact test

## All

``` r
df_prob_sRNA <- readRDS("data/df_prob_sRNA_pollen_wo_tRF_rRFs.Rds")
nb_unique_sRNAs <- dim(df_prob_sRNA)[[1]]

list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs[[i]],list_unique_sRNAs$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=1624432, e.g. AAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAA
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Union size=1624432, e.g. AAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAA
    Genome size=1624432
    # Contingency Table:
         notA     inA
    notB    0 1580877
    inB     0   43555
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.0
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=117840, e.g. AAAAAAAAAGGAATGCAACACGA AAAAAAAACAAGGTGGACCCGACT AAAAAAAACACTCGGCAAAGAACC
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=17121, e.g. AAAAAAAACCTGGATGTGCT AAAAAAACAAGGATCAACAAGACT AAAAAAACTCGTACGTGTTAGCCT
    Union size=144274, e.g. AAAAAAAAAGGAATGCAACACGA AAAAAAAACAAGGTGGACCCGACT AAAAAAAACACTCGGCAAAGAACC
    Genome size=1624432
    # Contingency Table:
            notA    inA
    notB 1480158 100719
    inB    26434  17121
    Overlapping p-value=0e+00
    Odds ratio=9.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=59995, e.g. AAAAAAAACAAGGTGGACCCGACT AAAAAAAACCAGGTGGGCCCGGCT AAAAAAAACCTGGATGTGCTGCCT
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=13146, e.g. AAAAAAACAAGGATCAACAAGACT AAAAAAACTCGTACGTGTTAGCCT AAAAAAAGAAGGAAAGCAACGGGA
    Union size=90404, e.g. AAAAAAAACAAGGTGGACCCGACT AAAAAAAACCAGGTGGGCCCGGCT AAAAAAAACCTGGATGTGCTGCCT
    Genome size=1624432
    # Contingency Table:
            notA   inA
    notB 1534028 46849
    inB    30409 13146
    Overlapping p-value=0e+00
    Odds ratio=14.2
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=50005, e.g. AAAAAAAACAAGGTGGACCCGACT AAAAAAAAGGTCAAGAAGGTAT AAAAAAAAGGTCAAGAAGGTATGA
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=12587, e.g. AAAAAAACAGCAAATCGAACTCGC AAAAAACCTGGATGTGCTGCCT AAAAAAGGCACCTAATCTTTACCGTCTCCACTG
    Union size=80973, e.g. AAAAAAAACAAGGTGGACCCGACT AAAAAAAAGGTCAAGAAGGTAT AAAAAAAAGGTCAAGAAGGTATGA
    Genome size=1624432
    # Contingency Table:
            notA   inA
    notB 1543459 37418
    inB    30968 12587
    Overlapping p-value=0e+00
    Odds ratio=16.8
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=35452, e.g. AAAAAAAAATTGGGTGCAGGCGGC AAAAAAAACAAGGTGGACCCGACT AAAAAAAACCTGGATGTGCTGC
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=10377, e.g. AAAAAACCTGGATGTGCTGCCT AAAAAAGTCACTATCAATGAATTCCCGAGCAATT AAAAAATGGGGGTTGTGTGGCC
    Union size=68630, e.g. AAAAAAAAATTGGGTGCAGGCGGC AAAAAAAACAAGGTGGACCCGACT AAAAAAAACCTGGATGTGCTGC
    Genome size=1624432
    # Contingency Table:
            notA   inA
    notB 1555802 25075
    inB    33178 10377
    Overlapping p-value=0e+00
    Odds ratio=19.4
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=17305, e.g. AAAAAAACAAGGATCAACAAGACT AAAAAAAGGAATGCAACACGAGGA AAAAAACCAGAGGGGCAACGACGT
    listB size=43555, e.g. AAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAA AAAAAAAAAAAAAAAAAAAAAAAAAA
    Intersection size=6418, e.g. AAAAAAACAAGGATCAACAAGACT AAAAAAAGGAATGCAACACGAGGA AAAAAACCTGGATGTGCTGCC
    Union size=54442, e.g. AAAAAAACAAGGATCAACAAGACT AAAAAAAGGAATGCAACACGAGGA AAAAAACCAGAGGGGCAACGACGT
    Genome size=1624432
    # Contingency Table:
            notA   inA
    notB 1569990 10887
    inB    37137  6418
    Overlapping p-value=0e+00
    Odds ratio=24.9
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1

## miRNAs

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_miRNA <- fasta_to_df("data/mature_zma_U_to_T.fa")

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% df_miRNA$sequence])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=34, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT AGAGTTGGAGGAAAGCAAACC
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Union size=34, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT AGAGTTGGAGGAAAGCAAACC
    Genome size=34
    # Contingency Table:
         notA inA
    notB    0  23
    inB     0  11
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.3
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=18, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=9, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Union size=20, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Genome size=34
    # Contingency Table:
         notA inA
    notB   14   9
    inB     2   9
    Overlapping p-value=0.023
    Odds ratio=6.6
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.4
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=9, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Union size=13, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Genome size=34
    # Contingency Table:
         notA inA
    notB   21   2
    inB     2   9
    Overlapping p-value=5e-05
    Odds ratio=38.2
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.7
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=14, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=9, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Union size=16, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Genome size=34
    # Contingency Table:
         notA inA
    notB   18   5
    inB     2   9
    Overlapping p-value=1.4e-03
    Odds ratio=14.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.6
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=14, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=9, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Union size=16, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Genome size=34
    # Contingency Table:
         notA inA
    notB   18   5
    inB     2   9
    Overlapping p-value=1.4e-03
    Odds ratio=14.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.6
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=10, e.g. AAGCTCAGGAGGGATAGCGCC CTGCACTGCCTCTTCCCTGGC GCTCACTGCTCTATCTGTCATC
    listB size=11, e.g. AAGCTCAGGAGGGATAGCGCC AGAAGAGAGAGAGTACAGCCT CCCGCCTTGCACCAAGTGAA
    Intersection size=7, e.g. AAGCTCAGGAGGGATAGCGCC GTTCAATAAAGCTGTGGGAAA TCGCTTGGTGCAGATCGGGAC
    Union size=14, e.g. AAGCTCAGGAGGGATAGCGCC CTGCACTGCCTCTTCCCTGGC GCTCACTGCTCTATCTGTCATC
    Genome size=34
    # Contingency Table:
         notA inA
    notB   20   3
    inB     4   7
    Overlapping p-value=4.8e-03
    Odds ratio=10.6
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.5

## PC-genes 24-nt

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

sRNA_MPGs <- as.character(unique(df_RPM_long_MPGs$sequence))

df_RPM_long_PC_genes <- readRDS("data/unitas/unitas_output_4M/df_RPM_long_PC_genes.Rds")

sRNA_PC_genes <- as.character(unique(df_RPM_long_PC_genes$sequence))

# sRNA PC without MPGs 
sRNA_PC_genes_clean <- setdiff(sRNA_PC_genes, sRNA_MPGs)

sRNA_PC_genes_clean_24nt <- sRNA_PC_genes_clean[nchar(sRNA_PC_genes_clean)==24]

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_PC_genes_clean_24nt])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=49747, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAAACTTTGACTACTCGTCT AAAAAAAAGACACTCGGCAAAGAA
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Union size=49747, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAAACTTTGACTACTCGTCT AAAAAAAAGACACTCGGCAAAGAA
    Genome size=49747
    # Contingency Table:
         notA   inA
    notB    0 48237
    inB     0  1510
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.0
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=6062, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAAAGACACTCGGCAAAGAA AAAAAAATCAAACCGTGGCTGCCT
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=758, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACTTGGATACAATGAATGGT AAAAATGGGGGTTGTGTGGCCATT
    Union size=6814, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAAAGACACTCGGCAAAGAA AAAAAAATCAAACCGTGGCTGCCT
    Genome size=49747
    # Contingency Table:
          notA  inA
    notB 42933 5304
    inB    752  758
    Overlapping p-value=2e-297
    Odds ratio=8.2
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=2877, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAATCAAACTGTGGCTGCCT AAAAAACAGCTACTGGACTTCCCG
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=524, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAATGGGGGTTGTGTGGCCATT AAAACGACCGGATGCGAGCGCTCT
    Union size=3863, e.g. AAAAAAAACCTGGATGTGCTGCCT AAAAAAATCAAACTGTGGCTGCCT AAAAAACAGCTACTGGACTTCCCG
    Genome size=49747
    # Contingency Table:
          notA  inA
    notB 45884 2353
    inB    986  524
    Overlapping p-value=1.1e-269
    Odds ratio=10.4
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=1865, e.g. AAAAAACCATTTTCCGGAGGAGAA AAAAAAGATGACGCGGGACGACCG AAAAAATTTATTTGTATTAGGCCC
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=395, e.g. AAAAATGGGGGTTGTGTGGCCATT AAAAGCGATCCAAGCGCAAGAGCT AAAAGGGCGGGCCTGGTGCAGCGG
    Union size=2980, e.g. AAAAAACCATTTTCCGGAGGAGAA AAAAAAGATGACGCGGGACGACCG AAAAAATTTATTTGTATTAGGCCC
    Genome size=49747
    # Contingency Table:
          notA  inA
    notB 46767 1470
    inB   1115  395
    Overlapping p-value=2e-222
    Odds ratio=11.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=1296, e.g. AAAAAATATGTAGTTGTGGGGGCT AAAAAGATGACGCAGGACGACCGT AAAAAGGAATAAAATGAAGGGACT
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=336, e.g. AAAAATGGGGGTTGTGTGGCCATT AAAACGACCGGATGCGAGCGCTCT AAAAGGGCGGGCCTGGTGCAGCGG
    Union size=2470, e.g. AAAAAATATGTAGTTGTGGGGGCT AAAAAGATGACGCAGGACGACCGT AAAAAGGAATAAAATGAAGGGACT
    Genome size=49747
    # Contingency Table:
          notA inA
    notB 47277 960
    inB   1174 336
    Overlapping p-value=2.5e-217
    Odds ratio=14.1
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=577, e.g. AAAAAATCCGTAGGTGTTAGCCTT AAAAAGGAATAAAATGAAGGGACT AAAAAGGGCGGGCCTGGTGCAGCG
    listB size=1510, e.g. AAAAAAGAAGATGCACCTTGTTGG AAAAACACAGATTACAGGCGGTCC AAAAACTTGGATACAATGAATGGT
    Intersection size=180, e.g. AAAAATGGGGGTTGTGTGGCCATT AAAAGGGCGGGCCTGGTGCAGCGG AAACGAGATACAGGTGGACAAGTC
    Union size=1907, e.g. AAAAAATCCGTAGGTGTTAGCCTT AAAAAGGAATAAAATGAAGGGACT AAAAAGGGCGGGCCTGGTGCAGCG
    Genome size=49747
    # Contingency Table:
          notA inA
    notB 47840 397
    inB   1330 180
    Overlapping p-value=3.3e-129
    Odds ratio=16.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1

``` r
summary <- list()

for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  print(fisher_test(list_unique_sRNAs_sub,i))
  summary[[i]] <- fisher_test(list_unique_sRNAs_sub,i)
}

#lapply(summary, function(x) x$p.value)
```

    [1] "pollen"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value = 1
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
       0 Inf
    sample estimates:
    odds ratio 
             0 

    [1] "F5"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
     7.335729 9.072939
    sample estimates:
    odds ratio 
      8.157651 

    [1] "F6"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      9.226365 11.627830
    sample estimates:
    odds ratio 
      10.36205 

    [1] "F7"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      9.905975 12.803247
    sample estimates:
    odds ratio 
      11.26828 

    [1] "F8"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
     12.24852 16.19561
    sample estimates:
    odds ratio 
      14.09092 

    [1] "F9"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
     13.48519 19.67168
    sample estimates:
    odds ratio 
      16.30771 

## MPG 24nt

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_RPM_long_MPGs <- readRDS("data/df_RPM_long_MPGs.Rds")

list_MPG_24nt <- df_RPM_long_MPGs %>% filter(size=="24") %>% pull(sequence) %>% unique() %>% droplevels()

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% list_MPG_24nt])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
# 5126
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=5126, e.g. AAAAAACTTTGTCAGTTGAGGCCT AAAAAAGAGGATCAGCTGATGACT AAAAAATATTGAGCCAGGACACTT
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Union size=5126, e.g. AAAAAACTTTGTCAGTTGAGGCCT AAAAAAGAGGATCAGCTGATGACT AAAAAATATTGAGCCAGGACACTT
    Genome size=5126
    # Contingency Table:
         notA  inA
    notB    0 4808
    inB     0  318
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=1407, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAACTAGGCTGTATTCGAGACC
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=229, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Union size=1496, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAACTAGGCTGTATTCGAGACC
    Genome size=5126
    # Contingency Table:
         notA  inA
    notB 3630 1178
    inB    89  229
    Overlapping p-value=1e-65
    Odds ratio=7.9
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=723, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAAGGGGGAGATTGAAAGGGAA AAAACCGGGTGTGACATAAGTGGT
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=167, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAAGGGGGAGATTGAAAGGGAA AAAACCGGGTGTGACATAAGTGGT
    Union size=874, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAAGGGGGAGATTGAAAGGGAA AAAACCGGGTGTGACATAAGTGGT
    Genome size=5126
    # Contingency Table:
         notA inA
    notB 4252 556
    inB   151 167
    Overlapping p-value=2.6e-64
    Odds ratio=8.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=486, e.g. AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT AAAACGATCTAGCACCGCGAAGGG
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=112, e.g. AAAACCGGGTGTGACATAAGTGGT AAAAGGGACCCCTAGGCGCATGGA AAACCGGGTGTGACATAAGTGGTA
    Union size=692, e.g. AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT AAAACGATCTAGCACCGCGAAGGG
    Genome size=5126
    # Contingency Table:
         notA inA
    notB 4434 374
    inB   206 112
    Overlapping p-value=1.4e-39
    Odds ratio=6.4
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=295, e.g. AAAAACTAGGCTGTATTCGAGACC AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=89, e.g. AAAACCGGGTGTGACATAAGTGGT AAACCTGCGACTTGGGCATAACCT AAAGAAGTGATCAAGGGCACAACT
    Union size=524, e.g. AAAAACTAGGCTGTATTCGAGACC AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT
    Genome size=5126
    # Contingency Table:
         notA inA
    notB 4602 206
    inB   229  89
    Overlapping p-value=8e-41
    Odds ratio=8.7
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=157, e.g. AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT AAAAGACTGCTACTCTTATCTGCC
    listB size=318, e.g. AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG AAAAAGGGGGAGATTGAAAGGGAA
    Intersection size=54, e.g. AAAACCGGGTGTGACATAAGTGGT AAATCCTAAGATGAGGAGGGGCCT AAATGTTGACTGTAGGACGAAACC
    Union size=421, e.g. AAAACAGTGCAACCATGAGGGTGG AAAACCGGGTGTGACATAAGTGGT AAAAGACTGCTACTCTTATCTGCC
    Genome size=5126
    # Contingency Table:
         notA inA
    notB 4705 103
    inB   264  54
    Overlapping p-value=1.6e-27
    Odds ratio=9.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1

``` r
summary <- list()

for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  print(fisher_test(list_unique_sRNAs_sub,i))
  summary[[i]] <- fisher_test(list_unique_sRNAs_sub,i)
}

#lapply(summary, print)
#lapply(summary, function(x) x$p.value)
#lapply(summary, function(x) x$estimate)
```

    [1] "pollen"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value = 1
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
       0 Inf
    sample estimates:
    odds ratio 
             0 

    [1] "F5"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      6.120589 10.329793
    sample estimates:
    odds ratio 
      7.924846 

    [1] "F6"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      6.622809 10.795424
    sample estimates:
    odds ratio 
      8.451025 

    [1] "F7"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
     4.95231 8.35481
    sample estimates:
    odds ratio 
      6.442279 

    [1] "F8"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      6.462856 11.591270
    sample estimates:
    odds ratio 
      8.674721 

    [1] "F9"

        Fisher's Exact Test for Count Data

    data:  mat
    p-value < 2.2e-16
    alternative hypothesis: true odds ratio is not equal to 1
    95 percent confidence interval:
      6.434177 13.427087
    sample estimates:
    odds ratio 
      9.334384 

## 24-PHAS

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_24_PHAS.Rds")

sRNA_PHAS <- as.character(unique(df_RPM_long_PHAS$sequence))

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_PHAS])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=21909, e.g. AAAAAAAGAAAGTTGACTTGTTGT AAAAAAATCTAAACTAACTCAACA AAAAAACTCAATAATAGACTACC
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Union size=21909, e.g. AAAAAAAGAAAGTTGACTTGTTGT AAAAAAATCTAAACTAACTCAACA AAAAAACTCAATAATAGACTACC
    Genome size=21909
    # Contingency Table:
         notA   inA
    notB    0 19945
    inB     0  1964
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=6208, e.g. AAAAAATTGTAAATCTGCTAAACA AAAAAGAAGAAAATGCCAGAGGAT AAAAATATACAGTGAATCGTCGCC
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=1569, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAAC
    Union size=6603, e.g. AAAAAATTGTAAATCTGCTAAACA AAAAAGAAGAAAATGCCAGAGGAT AAAAATATACAGTGAATCGTCGCC
    Genome size=21909
    # Contingency Table:
          notA  inA
    notB 15306 4639
    inB    395 1569
    Overlapping p-value=0e+00
    Odds ratio=13.1
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=3404, e.g. AAAAAATAAGGAGTATACCATTCT AAAAAATTGTAAATCTGCTAAACA AAAAATACATTTATGACCCTGACA
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=1235, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAACT
    Union size=4133, e.g. AAAAAATAAGGAGTATACCATTCT AAAAAATTGTAAATCTGCTAAACA AAAAATACATTTATGACCCTGACA
    Genome size=21909
    # Contingency Table:
          notA  inA
    notB 17776 2169
    inB    729 1235
    Overlapping p-value=0e+00
    Odds ratio=13.9
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.3
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=2879, e.g. AAAAATATGATTTGTATTCGGAGT AAAACACTGATTGAATCAGAACC AAAACACTGATTGAATCAGAACCT
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=1113, e.g. AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAAC AAAACCAATGAACAAGATCAACT
    Union size=3730, e.g. AAAAATATGATTTGTATTCGGAGT AAAACACTGATTGAATCAGAACC AAAACACTGATTGAATCAGAACCT
    Genome size=21909
    # Contingency Table:
          notA  inA
    notB 18179 1766
    inB    851 1113
    Overlapping p-value=0e+00
    Odds ratio=13.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.3
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=2312, e.g. AAAAAACTCAATAATAGACTACC AAAAAATTGTAAATCTGCTAAACA AAAAATTTCATGTGTAGA
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=980, e.g. AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAACT AAAACTGAACATCATAACATTGG
    Union size=3296, e.g. AAAAAACTCAATAATAGACTACC AAAAAATTGTAAATCTGCTAAACA AAAAATTTCATGTGTAGA
    Genome size=21909
    # Contingency Table:
          notA  inA
    notB 18613 1332
    inB    984  980
    Overlapping p-value=0e+00
    Odds ratio=13.9
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.3
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=1120, e.g. AAAAAACTCAATAATAGACTACC AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAACT
    listB size=1964, e.g. AAAAATGGTGGATCGAAGTAGTCG AAAACACAAGTGCACACATCA AAAACACTGATTGAATCAGAACCT
    Intersection size=612, e.g. AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAACT AAAACTGTGTCCAAAGATGGGATG
    Union size=2472, e.g. AAAAAACTCAATAATAGACTACC AAAACACTGATTGAATCAGAACCT AAAACCAATGAACAAGATCAACT
    Genome size=21909
    # Contingency Table:
          notA inA
    notB 19437 508
    inB   1352 612
    Overlapping p-value=0e+00
    Odds ratio=17.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2

## 21-PHAS

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_RPM_long_PHAS <- readRDS("data/df_RPM_long_21_PHAS.Rds")

sRNA_PHAS <- as.character(unique(df_RPM_long_PHAS$sequence))

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_PHAS])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=2460, e.g. AAAAACCCTGTGTTAGAG AAAAACCGTCGAACTTAATGTAAT AAAAAGAAACGGAGGGAG
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Union size=2460, e.g. AAAAACCCTGTGTTAGAG AAAAACCGTCGAACTTAATGTAAT AAAAAGAAACGGAGGGAG
    Genome size=2460
    # Contingency Table:
         notA  inA
    notB    0 2382
    inB     0   78
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.0
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=256, e.g. AAAAAGAAACGGAGGGAGTA AAAAAGTTGCTGTGGGCTGTGAGC AAAAGTTGCTGTGGGCTGTGAGCT
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=41, e.g. AAACCCGAATAGACCGAACCGAAT AACGACGATAATGAGGAGCCT AACGAGAAGAAGCATAATGTG
    Union size=293, e.g. AAAAAGAAACGGAGGGAGTA AAAAAGTTGCTGTGGGCTGTGAGC AAAAGTTGCTGTGGGCTGTGAGCT
    Genome size=2460
    # Contingency Table:
         notA inA
    notB 2167 215
    inB    37  41
    Overlapping p-value=2e-21
    Odds ratio=11.1
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=120, e.g. AAAAGTTGCTGTGGGCTGTGAGCT AAAGATCAACCGTCGTGTAGTGGT AAAGTCTTGTAGTCCTTCCTC
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=25, e.g. AAAGATCAACCGTCGTGTAGTGGT AACGACGATAATGAGGAGCCT AACGAGAAGAAGCATAATGTG
    Union size=173, e.g. AAAAGTTGCTGTGGGCTGTGAGCT AAAGATCAACCGTCGTGTAGTGGT AAAGTCTTGTAGTCCTTCCTC
    Genome size=2460
    # Contingency Table:
         notA inA
    notB 2287  95
    inB    53  25
    Overlapping p-value=2.7e-15
    Odds ratio=11.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=118, e.g. AAAAAGAAACGGAGGGAGTA AAAAGTTGCTGTGGGCTGTGAGCT AAACCCGAATAGACCGAACCGAAT
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=29, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACGACGATAATGAGGAGCCT
    Union size=167, e.g. AAAAAGAAACGGAGGGAGTA AAAAGTTGCTGTGGGCTGTGAGCT AAACCCGAATAGACCGAACCGAAT
    Genome size=2460
    # Contingency Table:
         notA inA
    notB 2293  89
    inB    49  29
    Overlapping p-value=5.5e-20
    Odds ratio=15.2
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=87, e.g. AAAACAGGTGGTAAAGAGGCC AAAAGTTGCTGTGGGCTGTGAGCT AAAATTTAGAATGGTTTGTCT
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=23, e.g. AACGACGATAATGAGGAGCCT AAGAATCGCCAGTGGAAACAT AAGGATTCCCATGTTAGTGCA
    Union size=142, e.g. AAAACAGGTGGTAAAGAGGCC AAAAGTTGCTGTGGGCTGTGAGCT AAAATTTAGAATGGTTTGTCT
    Genome size=2460
    # Contingency Table:
         notA inA
    notB 2318  64
    inB    55  23
    Overlapping p-value=1.6e-16
    Odds ratio=15.1
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=37, e.g. AAAATTTAGAATGGTTTGTCT AAATATTTTAGGAACCGAACCCGA AACAACTGATGAATGTGGCGT
    listB size=78, e.g. AAACCCGAATAGACCGAACCGAAT AAAGATCAACCGTCGTGTAGTGGT AACCGAACCCGAATAGACCGAATT
    Intersection size=11, e.g. AACGACGATAATGAGGAGCCT AATAGATGAACAGTAACACCGTAC ACATTACCTGAGATGCCGTCT
    Union size=104, e.g. AAAATTTAGAATGGTTTGTCT AAATATTTTAGGAACCGAACCCGA AACAACTGATGAATGTGGCGT
    Genome size=2460
    # Contingency Table:
         notA inA
    notB 2356  26
    inB    67  11
    Overlapping p-value=7e-09
    Odds ratio=14.8
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1

## TE 24-nt

``` r
list_unique_sRNAs <- readRDS("data/list_unique_sRNAs_18_37nt_pollen_wo_rRFs_tRFs.Rds")

df_RPM_long_TEs <- readRDS("data/df_RPM_long_TEs.Rds")

sRNA_TEs <- df_RPM_long_TEs %>% filter(size=="24") %>% pull(sequence) %>% unique() %>% as.character()

list_unique_sRNAs_sub <- lapply(list_unique_sRNAs, function(x) x[x %in% sRNA_TEs])

nb_unique_sRNAs <- length(list_unique_sRNAs_sub$pollen)
```

``` r
for (i in c("pollen","F5","F6","F7","F8","F9")){
  print(i)
  overlap <- newGeneOverlap(list_unique_sRNAs_sub[[i]],list_unique_sRNAs_sub$SC, genome.size=nb_unique_sRNAs)
  print(testGeneOverlap(overlap))
}
```

    [1] "pollen"
    Detailed information about this GeneOverlap object:
    listA size=81346, e.g. AAAAAAAATGACGCATGACGACCG AAAAAAACACTCGATAAACTCACC AAAAAAACATCATAGGGCAACTGA
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Union size=81346, e.g. AAAAAAAATGACGCATGACGACCG AAAAAAACACTCGATAAACTCACC AAAAAAACATCATAGGGCAACTGA
    Genome size=81346
    # Contingency Table:
         notA   inA
    notB    0 77893
    inB     0  3453
    Overlapping p-value=1
    Odds ratio=0.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.0
    [1] "F5"
    Detailed information about this GeneOverlap object:
    listA size=17838, e.g. AAAAAAACACTCGATAAACTCACC AAAAAAACGCTCGATAAACTCACC AAAAAAATGACGCATGACGACCGT
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=2201, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Union size=19090, e.g. AAAAAAACACTCGATAAACTCACC AAAAAAACGCTCGATAAACTCACC AAAAAAATGACGCATGACGACCGT
    Genome size=81346
    # Contingency Table:
          notA   inA
    notB 62256 15637
    inB   1252  2201
    Overlapping p-value=0e+00
    Odds ratio=7.0
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F6"
    Detailed information about this GeneOverlap object:
    listA size=8292, e.g. AAAAAAGCCGAGTCTGTCCCTGAT AAAAAAGGAAAAGAAGAAGAAGGG AAAAAAGTACTCGGCAAAGAACCC
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=1540, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAAGAAGATCCAGAAGAAGACC
    Union size=10205, e.g. AAAAAAGCCGAGTCTGTCCCTGAT AAAAAAGGAAAAGAAGAAGAAGGG AAAAAAGTACTCGGCAAAGAACCC
    Genome size=81346
    # Contingency Table:
          notA  inA
    notB 71141 6752
    inB   1913 1540
    Overlapping p-value=0e+00
    Odds ratio=8.5
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.2
    [1] "F7"
    Detailed information about this GeneOverlap object:
    listA size=5221, e.g. AAAAAAACACTCGATAAACTCACC AAAAACAAGGAAGCGGCGTTGACT AAAAACCAAGATCCCCAACGAGCT
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=1094, e.g. AAAAAGAAGATCCAGAAGAAGACC AAAACCGATCCGAAGTCTTGTACT AAAACCGGGTGTGACAGAAGTGGT
    Union size=7580, e.g. AAAAAAACACTCGATAAACTCACC AAAAACAAGGAAGCGGCGTTGACT AAAAACCAAGATCCCCAACGAGCT
    Genome size=81346
    # Contingency Table:
          notA  inA
    notB 73766 4127
    inB   2359 1094
    Overlapping p-value=0e+00
    Odds ratio=8.3
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F8"
    Detailed information about this GeneOverlap object:
    listA size=3347, e.g. AAAAAATCAAACGGCAAAAGGTAG AAAAACAAGGAAGCGGCGTTGACT AAAAACCATGATCCCCAAAGAGCT
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=795, e.g. AAAAAGGAATGCATGCATGAGTCA AAAAATGAGATACCAGTAAGGATC AAAACCGATCCGAAGTCTTGTACT
    Union size=6005, e.g. AAAAAATCAAACGGCAAAAGGTAG AAAAACAAGGAAGCGGCGTTGACT AAAAACCATGATCCCCAAAGAGCT
    Genome size=81346
    # Contingency Table:
          notA  inA
    notB 75341 2552
    inB   2658  795
    Overlapping p-value=0e+00
    Odds ratio=8.8
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1
    [1] "F9"
    Detailed information about this GeneOverlap object:
    listA size=1487, e.g. AAAAATTCGACGCAGAGGGGGTCT AAAACAAAACATGTGGTGCAAGCG AAAACAATGTACTAAGTCTGAGAA
    listB size=3453, e.g. AAAAAAGTACTCGGCAAAGAACCC AAAAACAGGTGGTGGACTTCCGGA AAAAACGATCTAGCACCGCGAAGG
    Intersection size=414, e.g. AAAACCGATCCGAAGTCTTGTACT AAAACCGGGTGTGACAGAAGTGGT AAAACCGGGTGTGACATAAGTGGT
    Union size=4526, e.g. AAAAATTCGACGCAGAGGGGGTCT AAAACAAAACATGTGGTGCAAGCG AAAACAATGTACTAAGTCTGAGAA
    Genome size=81346
    # Contingency Table:
          notA  inA
    notB 76820 1073
    inB   3039  414
    Overlapping p-value=3.9e-217
    Odds ratio=9.8
    Overlap tested using Fisher's exact test (alternative=greater)
    Jaccard Index=0.1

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
