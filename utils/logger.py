import logging
import sys
import coloredlogs

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)
coloredlogs.install(level='DEBUG', logger=logger)

file_handler = logging.FileHandler('../app_full.log')
file_handler.setLevel(logging.DEBUG)

error_file_handler = logging.FileHandler('../app_errors.log')
error_file_handler.setLevel(logging.ERROR)

formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

file_formatter = logging.Formatter(
    '%(asctime)s - %(name)s - %(levelname)s - %(pathname)s:%(lineno)d - %(message)s'
)

file_handler.setFormatter(file_formatter)
error_file_handler.setFormatter(file_formatter)

# logger.addHandler(file_handler)
# logger.addHandler(error_file_handler)

# logger.debug("This is a debug message. (File only)")
# logger.info("This is an info message. (Console & File)")
# logger.warning("This is a warning message. (Console & File)")
# logger.error("This is an error message. (Console, Full File, Error File)")
# logger.critical("This is a critical message. (Console, Full File, Error File)")
