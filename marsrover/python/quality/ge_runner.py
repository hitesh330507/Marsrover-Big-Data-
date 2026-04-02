import sys
import argparse
import great_expectations as ge
from great_expectations.data_context import get_context

def run_validation(checkpoint_name):
    # Initialize GE Context using the folder path.
    # Assumes run within the project root or Airflow mapped volume
    context_dir = "great_expectations"
    try:
        context = get_context(context_root_dir=context_dir)
        print(f"Loaded Great Expectations context from {context_dir}")
        
        print(f"Executing checkpoint: {checkpoint_name}...")
        results = context.run_checkpoint(checkpoint_name=checkpoint_name)
        
        if not results["success"]:
            print(f"Validation FAILED for checkpoint: {checkpoint_name}. Halting pipeline.")
            sys.exit(1)
            
        print(f"Validation PASSED for checkpoint: {checkpoint_name}.")
        sys.exit(0)
    except Exception as e:
        print(f"Error running validation: {e}")
        sys.exit(1)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Great Expectations validations.")
    parser.add_argument(
        "--checkpoint", 
        type=str, 
        default="batch_output_checkpoint",
        help="Name of the GE checkpoint to execute against Delta Lake"
    )
    args = parser.parse_args()
    
    run_validation(args.checkpoint)
