#!/bin/bash
#SBATCH -J remora                # Job name
#SBATCH --output=/scratch1/10208/chenboyin/frontera/remora/out/remora_%j.out
#SBATCH --error=/scratch1/10208/chenboyin/frontera/remora/err/remora_%j.err
#SBATCH -p development               # Queue (partition) name
#SBATCH -N 3                    # Total # of nodes (must be 1 for serial)
#SBATCH -n 3                   # Total # of mpi tasks (should be 1 for serial)
#SBATCH -t 01:00:00             # Run time (hh:mm:ss)

module load remora 
unset LD_PRELOAD
export REMORA_OUTDIR=/scratch1/10208/chenboyin/pwmig_work/remora_reports
# export REMORA_TMPDIR=/scratch1/10208/chenboyin/pwmig_work/remora_reports
remora ./multiple_nodes.sh  # or "remora ./serial_job" if running a serial job