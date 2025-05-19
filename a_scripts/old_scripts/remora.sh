#!/bin/bash
#SBATCH -J remora                # Job name
#SBATCH --output=/scratch1/10208/chenboyin/job_logs/remora/out/remora_%j.out
#SBATCH --error=/scratch1/10208/chenboyin/job_logs/remora/err/remora_%j.err
#SBATCH -p development               # Queue (partition) name
#SBATCH -N 2                    # Total # of nodes (must be 1 for serial)
#SBATCH -n 2                   # Total # of mpi tasks (should be 1 for serial)
#SBATCH -t 00:30:00             # Run time (hh:mm:ss)

module load remora
# export LD_LIBRARY_PATH=/opt/intel/compilers_and_libraries_2020.1.217/linux/compiler/lib/intel64_lin:/opt/intel/oneapi/compiler/2023.1.0/linux/compiler/lib/intel64_lin:/opt/apps/libfabric/1.7.1/lib:$LD_LIBRARY_PATH
export REMORA_OUTDIR=/scratch1/10208/chenboyin/pwmig_work/remora_reports
export REMORA_TMPDIR=/scratch1/10208/chenboyin/pwmig_work/remora_reports
remora ./dask.sh  # or "remora ./serial_job" if running a serial job

