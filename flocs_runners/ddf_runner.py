from .utils import add_slurm_skeleton_ddf, detect_compute_cluster, extract_obsid_from_ms, get_container_env_var, sdr
from .utils.sdr import DDFLiteValidationError, LoTSSSDRDownloader
import configparser
import glob
import os
import pathlib
import shlex
import shutil
import structlog
import subprocess
import sys
import tempfile
from pathlib import Path
from time import gmtime, strftime
from cyclopts import Parameter
from typing_extensions import Annotated, Optional

logger = structlog.getLogger()


class DDFConfig:
    """"""

    def __init__(
        self,
        mspath: str,
        ddfconfig: str,
        outdir: str = os.getcwd(),
    ):
        self.outdir = outdir
        self.cluster = detect_compute_cluster()
        self.mspath = mspath
        self.ddfconfig = ddfconfig

        filedir = os.path.join(os.path.abspath(mspath), "*pre-cal.ms")
        logger.info(f"Searching {filedir}")
        files = sorted(glob.glob(filedir))
        logger.info(f"Found {len(files)} files")
        if not len(files):
            logger.critical("No input MSes found")
            sys.exit(-1)

        try:
            self.obsid = extract_obsid_from_ms(files[0])
        except IndexError:
            self.obsid = "unknown"

    def setup_rundir(self, workdir):
        # TODO: fix tempdir structure to avoid nested tmpdir on Slurm submission.
        self.rundir = tempfile.mkdtemp(prefix=f"tmp.DDF-pipeline_L{self.obsid}.", dir=workdir)

    def move_results_from_rundir(self):
        self.make_symlinks_relative(self.rundir)
        source = self.rundir if self.restarting else pathlib.Path(self.rundir).parent.absolute().as_posix()
        outpath = self.get_results_path()
        logger.info(f"Copying results from {source} to: {outpath}")
        shutil.move(source, outpath)

    def get_results_path(self):
        date = strftime("%Y_%m_%d-%H_%M_%S", gmtime())
        return os.path.abspath(os.path.join(self.outdir, f"DDF-pipeline_L{self.obsid}_{date}"))

    def submit_restart(self, ddf_container: str, slurm_params: dict):
        command = ["apptainer", "exec", ddf_container, "pipeline.py", self.ddfconfig]
        normalize_links = [
            sys.executable,
            "-c",
            "import sys; from flocs_runners.ddf_runner import DDFConfig; DDFConfig.make_symlinks_relative(sys.argv[1])",
            self.rundir,
        ]
        log_path = os.path.join(self.rundir, "log_DDF-pipeline.txt")
        outpath = self.get_results_path()

        directives = []
        if slurm_params.get("time"):
            directives.append(f"#SBATCH -t {slurm_params['time']}")
        if slurm_params.get("cores"):
            directives.append(f"#SBATCH -c {slurm_params['cores']}")
        if slurm_params.get("queue"):
            directives.append(f"#SBATCH -p {slurm_params['queue']}")
        if slurm_params.get("account"):
            directives.append(f"#SBATCH -A {slurm_params['account']}")
        if slurm_params.get("memory"):
            directives.append(f"#SBATCH --mem {slurm_params['memory']}GB")
        directives.append(f"#SBATCH --job-name DDF-pipeline_L{self.obsid}")

        script = "\n".join(
            [
                "#!/bin/bash",
                *directives,
                f"cd {shlex.quote(self.rundir)} || exit $?",
                f"{shlex.join(command)} > {shlex.quote(log_path)} 2>&1",
                "status=$?",
                'if [ "$status" -eq 0 ]; then',
                f"    {shlex.join(normalize_links)} >> {shlex.quote(log_path)} 2>&1 || exit $?",
                "    cd / || exit $?",
                f"    mv -- {shlex.quote(self.rundir)} {shlex.quote(outpath)} || exit $?",
                "fi",
                'exit "$status"',
                "",
            ]
        )
        with open("temp_jobscript.sh", "w") as jobscript:
            jobscript.write(script)
        logger.info("Written restart jobscript to temp_jobscript.sh")
        out = subprocess.check_output(["sbatch", "temp_jobscript.sh"]).decode("utf-8")
        print(out)

    def run_restart(self, ddf_container: str, scheduler: str, slurm_params: dict):
        command = ["apptainer", "exec", ddf_container, "pipeline.py", self.ddfconfig]
        if scheduler in {"slurm", "slurm-srun"}:
            self.submit_restart(ddf_container, slurm_params)
            return
        if scheduler != "singleMachine":
            raise ValueError(f"Unsupported scheduler `{scheduler}` provided.")

        log_path = os.path.join(self.rundir, "log_DDF-pipeline.txt")
        logger.info(f"Restarting DDF-pipeline in {self.rundir} with command:\n{shlex.join(command)}")
        try:
            out = subprocess.check_output(command, cwd=self.rundir, stderr=subprocess.STDOUT)
            with open(log_path, "wb") as log_file:
                log_file.write(out)
            self.move_results_from_rundir()
        except subprocess.CalledProcessError as error:
            with open(log_path, "wb") as log_file:
                log_file.write(error.output or b"")

    def run_workflow(
        self,
        scheduler: str = "slurm",
        workdir: str = os.getcwd(),
        outdir: str = os.getcwd(),
        slurm_params: dict = {},
        restart: bool = False,
        use_node_scratch: bool = False,
    ):
        if restart:
            self.rundir = os.path.abspath(workdir)
            self.restarting = True
            if not os.path.isdir(self.rundir):
                raise NotADirectoryError(f"DDF restart directory does not exist: {self.rundir}")
            logger.info(f"Attempting to restart existing run from {self.rundir}.")
        elif use_node_scratch:
            self.rundir = workdir
            self.restarting = False
        else:
            self.setup_rundir(workdir)
            self.restarting = False
        self.setup_apptainer_variables(self.rundir)
        ddf_container = self.verify_ddf_container()
        logger.info(f"Running DDF-pipeline under {scheduler} in {self.rundir}")

        if restart:
            self.run_restart(ddf_container, scheduler, slurm_params)
            return

        if scheduler == "slurm":
            wrapped_cmd = add_slurm_skeleton_ddf(
                data_dir=os.path.abspath(self.mspath),
                workdir=os.path.abspath(self.rundir),
                outdir=os.path.abspath(outdir),
                configfile=self.ddfconfig,
                job_name=f"DDF-pipeline_L{self.obsid}",
                cluster=self.cluster,
                **slurm_params,
            )
            with open("temp_jobscript.sh", "w") as f:
                f.write(wrapped_cmd)
            logger.info("Written temporary jobscript to temp_jobscript.sh")
            out = subprocess.check_output(["sbatch", "temp_jobscript.sh"]).decode("utf-8")
            print(out)
        elif scheduler == "slurm-srun":
            wrapped_cmd = add_slurm_skeleton_ddf(
                data_dir=os.path.abspath(self.mspath),
                workdir=os.path.abspath(self.rundir),
                outdir=os.path.abspath(outdir),
                configfile=self.ddfconfig,
                job_name=f"DDF-pipeline_L{self.obsid}",
                cluster=self.cluster,
                **slurm_params,
            )
            with open("temp_jobscript.sh", "w") as f:
                f.write(wrapped_cmd)
            logger.info("Written temporary jobscript to temp_jobscript.sh")
            out = subprocess.check_output(["sbatch", "temp_jobscript.sh"]).decode("utf-8")
            print(out)
        elif scheduler == "singleMachine":
            cmd = f"apptainer exec {ddf_container} make_mslists.py force"
            logger.info(f"Running command:\n{cmd}")
            out = subprocess.check_output(cmd.split(" "), stderr=subprocess.STDOUT)
            with open("big-mslist.txt", "w") as mslist:
                for ms in sorted(Path(os.getcwd()).glob("*pre-cal.ms")):
                    mslist.write(f"{ms.name}\n")

            cmd = f"apptainer exec {ddf_container} pipeline.py {self.ddfconfig}"
            logger.info(f"Running command:\n{cmd}")
            try:
                out = subprocess.check_output(cmd.split(" "))
                with open("log_DDF-pipeline.txt", "wb") as f:
                    f.write(out)
                self.move_results_from_rundir()
            except subprocess.CalledProcessError as e:
                with open("log_DDF-pipeline.txt", "wb") as f:
                    f.write(e.stdout)
                if e.stderr:
                    with open("log_DDF-pipeline_err.txt", "wb") as f:
                        f.write(e.stderr)

    def verify_ddf_container(self) -> str:
        ddf_container = os.path.join(os.environ["CWL_SINGULARITY_CACHE"], "ddf-pipeline.sif")
        if not os.path.isfile(ddf_container):
            logger.critical("Container `ddf-pipeline.sif` not found in $CWL_SINGULARITY_CACHE")
            raise RuntimeError("No viable ddf-pipeline container was found.")
        return ddf_container

    def setup_apptainer_variables(self, workdir):
        try:
            out = subprocess.check_output(["singularity", "--version"]).decode("utf-8").strip()
        except subprocess.CalledProcessError:
            out = subprocess.check_output(["apptainer", "--version"]).decode("utf-8").strip()
        if "apptainer" in out:
            if "APPTAINER_BINDPATH" not in os.environ:
                os.environ["APPTAINER_BINDPATH"] = f"{os.path.dirname(workdir)}"
            else:
                os.environ["APPTAINER_BINDPATH"] = f"{workdir}" + f",{os.environ['APPTAINER_BINDPATH']}"
        elif "singularity" in out:
            if "SINGULARITY_BINDPATH" not in os.environ:
                os.environ["SINGULARITY_BINDPATH"] = f"{os.path.dirname(workdir)}"
            else:
                os.environ["SINGULARITY_BINDPATH"] = (
                    f"{os.path.dirname(workdir)}" + f",{os.environ['SINGULARITY_BINDPATH']}"
                )

    def setup_toil_directories(self, workdir: str) -> tuple[str, str]:
        dir_coordination = os.path.join(workdir, "coordination")
        try:
            os.mkdir(dir_coordination)
        except FileExistsError:
            print("Coordination directory already exists, not overwriting.")

        dir_slurmlogs = os.path.join(get_container_env_var("LOGSDIR"), "slurmlogs")
        try:
            os.mkdir(dir_slurmlogs)
        except FileExistsError:
            print("Slurm log directory already exists, not overwriting.")

        return (dir_coordination, dir_slurmlogs)

    def prepare_config_lite(self, ddf_lite_product_path: Path):
        config = configparser.ConfigParser()
        config.optionxform = str
        with open(self.ddfconfig, "r") as f:
            config.read_file(f)
        if "inputmodel" not in config.keys():
            config.add_section("inputmodel")
        config.set(
            "inputmodel",
            "basedicomodel",
            (ddf_lite_product_path / "image_full_ampphase_di_m").as_posix(),
        )
        config.set(
            "inputmodel",
            "basemaskname",
            (ddf_lite_product_path / "image_full_ampphase_di_m.NS.mask01.fits").as_posix(),
        )
        config.set(
            "inputmodel",
            "baseimagename",
            (ddf_lite_product_path / "image_full_ampphase_di_m.NS.app.restored.fits").as_posix(),
        )

        config.set(
            "image",
            "clusterfile",
            (ddf_lite_product_path / "image_dirin_SSD_m.npy.ClusterCat.npy").as_posix(),
        )

        new_config = ddf_lite_product_path / f"ddf-lite_L{self.obsid}.cfg"
        with new_config.open("w") as f:
            config.write(f)
        self.ddfconfig = new_config.as_posix()

    @staticmethod
    def make_symlinks_relative(rundir: str):
        """Make internal solution links relative before moving the run directory."""
        root = Path(rundir)
        for link in (root / "SOLSDIR").rglob("*.npz"):
            if link.is_symlink():
                target = Path(os.readlink(link))
                if target.is_absolute() and target.is_relative_to(root):
                    if not link.is_file():
                        raise FileNotFoundError(f"Missing DDF solution: {link} -> {target}")
                    link.unlink()
                    link.symlink_to(os.path.relpath(target, link.parent))


def ddf_pipeline(
    mspath: Annotated[str, Parameter(help="Directory where MSes are located.")],
    config_file: Annotated[str, Parameter(help="Configuration file containing the ddf-pipeline settings.")],
    lite: Annotated[
        bool, Parameter(help="Run ddf-lite. Requires less compute by starting from a LoTSS model.")
    ] = False,
    scheduler: Annotated[
        str,
        Parameter(help="System scheduler to use."),
    ] = "singleMachine",
    rundir: Annotated[
        str,
        Parameter(help="Directory to run in."),
    ] = os.getcwd(),
    outdir: Annotated[
        str,
        Parameter(help="Directory to move outputs to."),
    ] = os.getcwd(),
    slurm_queue: Annotated[
        str,
        Parameter(help="Slurm queue to run jobs on."),
    ] = "",
    slurm_account: Annotated[
        str,
        Parameter(help="Slurm account to use."),
    ] = "",
    slurm_time: Annotated[
        str,
        Parameter(help="Slurm time limit to use."),
    ] = "72:00:00",
    slurm_cores: Annotated[
        int,
        Parameter(help="Slurm cores to reserve."),
    ] = 32,
    slurm_memory: Annotated[
        Optional[int],
        Parameter(help="Slurm memory to reserve."),
    ] = None,
    restart: Annotated[
        bool,
        Parameter(help="Restart an existing DDF-pipeline run."),
    ] = False,
    use_node_scratch: Annotated[
        bool,
        Parameter(
            help="[slurm] this will run the pipeline on the node's local $TMPDIR instead of a user-defined rundir."
        ),
    ] = False,
):
    logger.info("Starting ddf-pipeline")
    args = locals()
    config = DDFConfig(
        args["mspath"],
        os.path.abspath(args["config_file"]),
        outdir=outdir,
    )
    if args["lite"]:
        field_id = sdr.get_field_id(list(Path(args["mspath"]).glob("*pre-cal.ms"))[0])
        output_dir = Path.cwd() / f"ddf_lite_{field_id}"
        output_dir.mkdir(exist_ok=True)
        try:
            downloader = LoTSSSDRDownloader(output_dir=output_dir)
            downloader.find_record(field_id)
            downloader.download_products()
            downloader.extract_products()
            downloader.validate_products()
            config.prepare_config_lite(output_dir)
        except LookupError:
            logger.warning("Observation is not an exact LoTSS pointing. DDF-lite is not yet available for this.")
        except DDFLiteValidationError:
            logger.critical("One or more LoTSS products failed to validate.")

    if args["use_node_scratch"]:
        args["rundir"] = "$TMPDIR"
    config.run_workflow(
        scheduler=args["scheduler"],
        slurm_params={
            "queue": args["slurm_queue"],
            "account": args["slurm_account"],
            "time": args["slurm_time"],
            "cores": args["slurm_cores"],
            "memory": args["slurm_memory"],
        },
        workdir=args["rundir"],
        outdir=args["outdir"],
        restart=args["restart"],
        use_node_scratch=args["use_node_scratch"],
    )
