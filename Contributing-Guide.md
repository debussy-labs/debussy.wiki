# How to Contribute

We'd love to accept your patches and contributions to this project. There are
just a few small guidelines you need to follow.

## Code Reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult
[GitHub Help](https://help.github.com/articles/about-pull-requests/) for more
information on using pull requests.

Before opening a pull request to suggest a feature change, please open a [Github Issue](https://github.com/DotzInc/debussy_concert/issues) to discuss the use-case and feature proposal with the project maintainers. After this aligment, you can fork the project, improve it and open a pull request!

## Development

Debussy is currently beign developed on native `Ubuntu`/`Debian` linux distributions or through [Windows Subsystem for Linux (WSL)](https://docs.microsoft.com/en-us/windows/wsl/install). It may not work properly on other OS such as `MacOS`, `Windows`/`cygwin`, or `CentOS`/`Fedora`/`FreeBSD`, etc.

For development or trying out Debussy, we recommend using [Astro](https://github.com/astronomer/astro-cli), mounting the path to the project on the `docker-compose.override.yml` file, according Astro's [docs](https://docs.astronomer.io/software/customize-image#:~:text=Docker%20Compose%20override%E2%80%8B,to%20your%20Astro%20project%20directory.).

### Dependencies

* make: https://www.gnu.org/software/make/manual/make.html
* Python 3.8.x or 3.9.x: https://wiki.python.org/moin/BeginnersGuide/Download
* gcloud SDK (for interacting with GCP): https://cloud.google.com/sdk/docs/install
* Apache Airflow: https://airflow.apache.org/

## Attribution

This Code of Conduct is adapted from the [Contributor Covenant][homepage], version 1.4,
available at https://www.contributor-covenant.org/version/1/4/code-of-conduct.html

[homepage]: https://www.contributor-covenant.org

For answers to common questions about this code of conduct, see
https://www.contributor-covenant.org/faq